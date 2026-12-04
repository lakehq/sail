// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::TableReference;
use datafusion_expr::{Expr, LogicalPlan, SubqueryAlias};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::catalog::{LakehouseOperation, TableKind};
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, RowLevelTarget, SourceInfo,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::{LakeRelationResolution, LakeRelationWrite};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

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

    pub(super) async fn resolve_row_level_target(
        &self,
        table: &spec::ObjectName,
        state: &mut PlanResolverState,
    ) -> PlanResult<RowLevelTarget> {
        if let [format, path] = table.parts() {
            let format = format.as_ref().to_ascii_lowercase();
            let registry = self.ctx.extension::<DataSourceRegistry>()?;
            if let Ok(lake_source) = registry.get_lake_source(&format) {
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
                    .await?;
                return Ok(RowLevelTarget {
                    table_name: table.clone().into(),
                    format,
                    location,
                    partition_by: vec![],
                    options: vec![OptionLayer::TablePropertyList {
                        items: metadata.properties,
                    }],
                    lakehouse_table: None,
                });
            }
        }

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
                    ) => return Err(error.into()),
                    Err(base_error) => return Err(base_error.into()),
                };
                let TableKind::Table { format, .. } = &base_lookup.0.kind else {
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
                    LakeRelationResolution::Unrecognized => return Err(error.into()),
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
            Err(error) => return Err(error.into()),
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
                let mut options = vec![OptionLayer::TablePropertyList {
                    items: properties.clone(),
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
                    partition_by: partition_by
                        .iter()
                        .map(|field| field.column.clone())
                        .collect(),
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
