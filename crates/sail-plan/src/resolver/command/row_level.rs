// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use datafusion_common::{DataFusionError, TableReference};
use datafusion_expr::{Expr, LogicalPlan, SubqueryAlias};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::catalog::{LakehouseOperation, MetadataPointerAuthority, TableKind};
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, RowLevelTarget, SourceInfo,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::{LakeRelationResolution, LakeRelationWrite};
use url::Url;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

pub(in crate::resolver) fn is_sql_path_identifier(candidate: &str) -> bool {
    Path::new(candidate).is_absolute()
        || candidate.contains(":/")
        || candidate.starts_with("./")
        || candidate.starts_with("../")
        || candidate.contains(['/', '\\'])
        || Url::parse(candidate).is_ok_and(|u| !u.cannot_be_a_base() && u.scheme().len() > 1)
}

pub(in crate::resolver) fn is_missing_lake_path_datafusion_error(err: &DataFusionError) -> bool {
    sail_common_datafusion::error::is_missing_lake_table_location_error(err)
}

pub(in crate::resolver) fn map_missing_lake_path_error(
    err: DataFusionError,
    raw_path: &str,
) -> PlanError {
    if is_missing_lake_path_datafusion_error(&err) {
        PlanError::analysis(format!("[PATH_NOT_FOUND] Path does not exist: {raw_path}"))
    } else {
        PlanError::from(err)
    }
}

pub(in crate::resolver) fn map_plan_missing_lake_path_error(
    err: PlanError,
    raw_path: &str,
) -> PlanError {
    match err {
        PlanError::DataFusionError(df_err) => map_missing_lake_path_error(df_err, raw_path),
        other => other,
    }
}

impl PlanResolver<'_> {
    pub(super) fn validate_row_level_condition(
        &self,
        command: &str,
        condition: &Expr,
    ) -> PlanResult<()> {
        if condition.is_volatile() {
            return Err(PlanError::AnalysisError(format!(
                "Non-deterministic expressions are not allowed in {command} conditions"
            )));
        }
        Ok(())
    }

    pub(super) async fn resolve_row_level_table_plan(
        &self,
        name: spec::ObjectName,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let read = spec::ReadNamedTable {
            name,
            temporal: None,
            sample: None,
            options: vec![],
        };
        let plan = spec::QueryPlan::new(spec::QueryNode::Read {
            read_type: spec::ReadType::NamedTable(Box::new(read)),
            is_streaming: false,
        });
        self.resolve_query_plan(plan, state).await
    }

    pub(super) fn apply_row_level_table_alias(
        &self,
        plan: LogicalPlan,
        alias: &str,
    ) -> PlanResult<LogicalPlan> {
        Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
            Arc::new(plan),
            TableReference::Bare {
                table: Arc::from(alias.to_string()),
            },
        )?))
    }

    async fn resolve_direct_lake_path_row_level_target(
        &self,
        table: &spec::ObjectName,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<RowLevelTarget>> {
        let [format, path] = table.parts() else {
            return Ok(None);
        };
        if !is_sql_path_identifier(path.as_ref()) {
            return Ok(None);
        }
        let format = format.as_ref().to_ascii_lowercase();
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let Ok(lake_source) = registry.get_lake_source(&format) else {
            return Ok(None);
        };
        let location = path.as_ref().to_string();
        let metadata = lake_source
            .infer_metadata(
                &self.ctx.state(),
                SourceInfo {
                    paths: vec![location.clone()],
                    lakehouse_table: None,
                    schema: None,
                    constraints: Default::default(),
                    partition_by: vec![],
                    bucket_by: None,
                    sort_order: vec![],
                    options: vec![],
                    read_case_sensitive: self.config.case_sensitive,
                    snapshot_pins: state.existing_lake_snapshot_pins(),
                },
            )
            .await
            .map_err(|err| map_missing_lake_path_error(err, &location))?;
        Ok(Some(RowLevelTarget {
            table_name: table.clone().into(),
            format,
            location,
            partition_by: metadata
                .partition_by
                .unwrap_or_default()
                .into_iter()
                .map(|f| f.column)
                .collect(),
            options: vec![OptionLayer::TablePropertyList {
                items: metadata.properties,
            }],
            lakehouse_table: None,
        }))
    }

    pub(super) async fn resolve_row_level_target(
        &self,
        table: &spec::ObjectName,
        state: &mut PlanResolverState,
    ) -> PlanResult<RowLevelTarget> {
        let catalog_manager = self.ctx.extension::<CatalogManager>()?;
        let table_name: Vec<String> = table.clone().into();
        // The target shares the catalog lookup of its scan and of the other reads in the
        // statement, so that the operation is planned on the table metadata that it reads.
        let lookup = Self::lookup_catalog_table_or_view(&catalog_manager, &table_name, state).await;
        let (lookup, table_name, relation_write_options) = match lookup {
            Ok(lookup) => (lookup, table_name, Vec::new()),
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::NotSupported(_)) => {
                let Some((candidate_name, base_reference)) = table_name.split_last() else {
                    return Err(error.into());
                };
                if base_reference.is_empty() {
                    return Err(error.into());
                }
                let base_lookup = match Self::lookup_catalog_table_or_view(
                    &catalog_manager,
                    base_reference,
                    state,
                )
                .await
                {
                    Ok(lookup) => lookup,
                    Err(
                        CatalogError::NotFound(_, _)
                        | CatalogError::NotSupported(_)
                        | CatalogError::InvalidArgument(_),
                    ) => {
                        if let Some(target) = self
                            .resolve_direct_lake_path_row_level_target(table, state)
                            .await?
                        {
                            return Ok(target);
                        }
                        return Err(error.into());
                    }
                    Err(base_error) => {
                        if let Some(target) = self
                            .resolve_direct_lake_path_row_level_target(table, state)
                            .await?
                        {
                            return Ok(target);
                        }
                        return Err(base_error.into());
                    }
                };
                let TableKind::Table { format, .. } = &base_lookup.0.kind else {
                    if let Some(target) = self
                        .resolve_direct_lake_path_row_level_target(table, state)
                        .await?
                    {
                        return Ok(target);
                    }
                    return Err(error.into());
                };
                let registry = self.ctx.extension::<DataSourceRegistry>()?;
                let Some(lake_source) = registry.get_lake_source_if_supported(format)? else {
                    return Err(error.into());
                };
                let Some(relation_provider) = lake_source.relation_provider() else {
                    return Err(error.into());
                };
                match relation_provider.resolve_relation(candidate_name) {
                    LakeRelationResolution::Unrecognized => {
                        if let Some(target) = self
                            .resolve_direct_lake_path_row_level_target(table, state)
                            .await?
                        {
                            return Ok(target);
                        }
                        return Err(error.into());
                    }
                    LakeRelationResolution::Unsupported { reason } => {
                        return Err(PlanError::unsupported(reason));
                    }
                    LakeRelationResolution::Supported(relation) => match relation.write() {
                        LakeRelationWrite::Disallowed { reason } => {
                            return Err(PlanError::invalid(reason.clone()));
                        }
                        LakeRelationWrite::Options(options) => {
                            (base_lookup, base_reference.to_vec(), options.clone())
                        }
                    },
                }
            }
            Err(error) => {
                if let Some(target) = self
                    .resolve_direct_lake_path_row_level_target(table, state)
                    .await?
                {
                    return Ok(target);
                }
                return Err(error.into());
            }
        };
        let (status, resolved) = lookup.as_ref();
        match &status.kind {
            TableKind::Table {
                location,
                format,
                partition_by,
                properties,
                ..
            } => {
                let normalized_format = format.to_ascii_lowercase();
                let location = location.clone().ok_or_else(|| {
                    PlanError::invalid(format!("table does not have a location: {table:?}"))
                })?;
                let resolved = resolved.as_ref().ok_or_else(|| {
                    PlanError::internal("catalog table without lakehouse resolution")
                })?;
                let lakehouse_table = self
                    .begin_resolved_table_access(resolved, LakehouseOperation::Write)
                    .await?;
                let (effective_properties, effective_partition_by) = if normalized_format == "delta"
                    && matches!(
                        resolved.execution.pointer,
                        MetadataPointerAuthority::StorageDiscovery
                            | MetadataPointerAuthority::DeltaRatifiedCommits
                    ) {
                    let registry = self.ctx.extension::<DataSourceRegistry>()?;
                    let lake_source = registry.get_lake_source(&normalized_format)?;
                    match lake_source
                        .infer_metadata(
                            &self.ctx.state(),
                            SourceInfo {
                                paths: vec![location.clone()],
                                lakehouse_table: Some(lakehouse_table.clone()),
                                schema: None,
                                constraints: Default::default(),
                                partition_by: vec![],
                                bucket_by: None,
                                sort_order: vec![],
                                options: vec![OptionLayer::TablePropertyList {
                                    items: properties.clone(),
                                }],
                                read_case_sensitive: self.config.case_sensitive,
                                snapshot_pins: state.existing_lake_snapshot_pins(),
                            },
                        )
                        .await
                    {
                        Ok(metadata) => {
                            let existing_keys: HashSet<String> = metadata
                                .properties
                                .iter()
                                .map(|(k, _)| k.to_lowercase())
                                .collect();
                            let mut merged_props = metadata.properties;
                            for (k, v) in properties {
                                if k.get(..7)
                                    .is_some_and(|p| p.eq_ignore_ascii_case("option."))
                                    && k.len() > 7
                                    && !existing_keys.contains(&k.to_lowercase())
                                {
                                    merged_props.push((k.clone(), v.clone()));
                                }
                            }
                            let part_cols = metadata
                                .partition_by
                                .map(|fields| fields.into_iter().map(|f| f.column).collect())
                                .unwrap_or_else(|| {
                                    partition_by.iter().map(|f| f.column.clone()).collect()
                                });
                            (merged_props, part_cols)
                        }
                        Err(err) if is_missing_lake_path_datafusion_error(&err) => (
                            properties.clone(),
                            partition_by.iter().map(|f| f.column.clone()).collect(),
                        ),
                        Err(err) => return Err(err.into()),
                    }
                } else {
                    (
                        properties.clone(),
                        partition_by.iter().map(|f| f.column.clone()).collect(),
                    )
                };
                let mut options = vec![OptionLayer::TablePropertyList {
                    items: effective_properties,
                }];
                if !relation_write_options.is_empty() {
                    options.push(OptionLayer::OptionList {
                        items: relation_write_options,
                    });
                }
                Ok(RowLevelTarget {
                    table_name,
                    format: normalized_format,
                    location,
                    partition_by: effective_partition_by,
                    options,
                    lakehouse_table: Some(lakehouse_table),
                })
            }
            _ => Err(PlanError::unsupported(
                "row-level operations are only supported against tables",
            )),
        }
    }
}
