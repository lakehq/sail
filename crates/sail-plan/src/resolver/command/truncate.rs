// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::DFSchema;
use datafusion_expr::{EmptyRelation, Extension, LogicalPlan};
use sail_catalog::command::CatalogCommand;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::RowLevelOperation;
use sail_logical_plan::barrier::BarrierNode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::command::row_level::is_sql_path_identifier;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_truncate(
        &self,
        table: spec::ObjectName,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        if let [format, path] = table.parts()
            && is_sql_path_identifier(path.as_ref())
            && registry
                .get_lake_source(&format.as_ref().to_ascii_lowercase())
                .is_ok()
        {
            let target = self.resolve_row_level_target(&table, state).await?;
            let source = registry.get_lake_source(&target.format)?;
            let target_plan = Arc::new(self.resolve_row_level_table_plan(table, state).await?);
            let truncate = source
                .plan_row_level_operation(
                    &self.ctx.state(),
                    RowLevelOperation::Truncate {
                        target_plan,
                        target: Box::new(target),
                    },
                )
                .await?;
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(BarrierNode::new(
                    vec![Arc::new(truncate)],
                    Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: Arc::new(DFSchema::empty()),
                    })),
                )),
            }));
        }
        // Resolve views before format paths, including temporary views shadowing tables.
        let manager = self.ctx.extension::<CatalogManager>()?;
        let reference: Vec<String> = table.clone().into();
        let lookup_table = match Self::lookup_catalog_table_or_view(&manager, &reference, state)
            .await
        {
            Ok(lookup) => {
                let status = &lookup.0;
                match &status.kind {
                    TableKind::Table { format, .. } => {
                        let canonical_name = || {
                            status
                                .catalog
                                .clone()
                                .into_iter()
                                .chain(status.database.clone())
                                .chain(std::iter::once(status.name.clone()))
                                .collect::<Vec<_>>()
                        };
                        if registry
                            .get_lake_source(&format.to_ascii_lowercase())
                            .is_err()
                        {
                            return self.resolve_catalog_command(CatalogCommand::TruncateTable {
                                table: canonical_name(),
                            });
                        }
                        // A namespace named delta/iceberg is not a format path. Preserve
                        // the catalog resolution for both target metadata and its read plan.
                        match &lookup.1 {
                            Some(resolved) => {
                                spec::ObjectName::from(resolved.execution.catalog_table.clone())
                            }
                            None => spec::ObjectName::from(canonical_name()),
                        }
                    }
                    _ => {
                        return Err(PlanError::unsupported(format!(
                            "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
                            status.name
                        )));
                    }
                }
            }
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::NotSupported(_)) => {
                if let Some((candidate_name, base_reference)) = reference.split_last()
                    && !base_reference.is_empty()
                    && let Ok(base_lookup) =
                        Self::lookup_catalog_table_or_view(&manager, base_reference, state).await
                    && let TableKind::Table { format, .. } = &base_lookup.0.kind
                    && let Some(lake_source) = registry.get_lake_source_if_supported(format)?
                    && let Some(relation_provider) = lake_source.relation_provider()
                    && !matches!(
                        relation_provider.resolve_relation(candidate_name),
                        sail_common_datafusion::lakerelation::LakeRelationResolution::Unrecognized
                    )
                {
                    table
                } else {
                    return Err(error.into());
                }
            }
            Err(error) => return Err(error.into()),
        };
        let target = self.resolve_row_level_target(&lookup_table, state).await?;
        let source = registry.get_lake_source(&target.format)?;
        let target_plan = Arc::new(
            self.resolve_row_level_table_plan(lookup_table, state)
                .await?,
        );
        let truncate = source
            .plan_row_level_operation(
                &self.ctx.state(),
                RowLevelOperation::Truncate {
                    target_plan,
                    target: Box::new(target),
                },
            )
            .await?;
        // Drain the transaction before returning an empty command result. LIMIT 0
        // would allow the optimizer to eliminate the mutation entirely.
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(BarrierNode::new(
                vec![Arc::new(truncate)],
                Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(DFSchema::empty()),
                })),
            )),
        }))
    }
}
