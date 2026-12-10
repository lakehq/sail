// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::{EmptyRelation, Expr, Extension, LogicalPlan, col, lit};
use sail_catalog::command::CatalogCommand;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::catalog::{CatalogPartitionField, PartitionTransform, TableKind};
use sail_common_datafusion::datasource::{DataSourceRegistry, DeleteInfo, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::RowLevelOperation;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_logical_plan::barrier::BarrierNode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_truncate(
        &self,
        table: spec::ObjectName,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let path_format = match table.parts() {
            [format, _] => registry
                .get_lake_source(&format.as_ref().to_ascii_lowercase())
                .ok(),
            _ => None,
        };
        // Resolve views before format paths, including temporary views shadowing tables.
        let manager = self.ctx.extension::<CatalogManager>()?;
        let reference: Vec<String> = table.clone().into();
        let mut catalog_partition_by: Option<Vec<CatalogPartitionField>> = None;
        let lookup_table = match Self::lookup_catalog_table_or_view(&manager, &reference, state)
            .await
        {
            Ok(lookup) => {
                let status = &lookup.0;
                match &status.kind {
                    TableKind::Table {
                        format,
                        columns,
                        partition_by,
                        is_external,
                        ..
                    } => {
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
                            let resolved_partition = if partition.is_empty() {
                                vec![]
                            } else {
                                if *is_external {
                                    return Err(PlanError::unsupported(format!(
                                        "[CANNOT_TRUNCATE_EXTERNAL_TABLE] Operation not allowed: TRUNCATE TABLE on external tables: `{}`.",
                                        status.name
                                    )));
                                }
                                self.resolve_file_truncate_partition(
                                    &status.name,
                                    columns,
                                    partition_by,
                                    partition,
                                    state,
                                )
                                .await?
                            };
                            return self.resolve_catalog_command(CatalogCommand::TruncateTable {
                                table: canonical_name(),
                                partition: resolved_partition,
                            });
                        }
                        if !partition_by.is_empty() {
                            catalog_partition_by = Some(partition_by.clone());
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
            Err(CatalogError::NotFound(_, _)) if path_format.is_some() => table,
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::NotSupported(_)) => {
                if let Some((candidate_name, base_reference)) = reference.split_last()
                    && !base_reference.is_empty()
                    && let Ok(base_lookup) =
                        Self::lookup_catalog_table_or_view(&manager, base_reference, state).await
                    && let TableKind::Table {
                        format,
                        partition_by,
                        ..
                    } = &base_lookup.0.kind
                    && let Some(lake_source) = registry.get_lake_source_if_supported(format)?
                    && let Some(relation_provider) = lake_source.relation_provider()
                    && !matches!(
                        relation_provider.resolve_relation(candidate_name),
                        sail_common_datafusion::lakerelation::LakeRelationResolution::Unrecognized
                    )
                {
                    if !partition_by.is_empty() {
                        catalog_partition_by = Some(partition_by.clone());
                    }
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
        let truncate = if partition.is_empty() {
            source
                .plan_row_level_operation(
                    &self.ctx.state(),
                    RowLevelOperation::Truncate {
                        target_plan,
                        target: Box::new(target),
                    },
                )
                .await?
        } else {
            let partition_by = match catalog_partition_by {
                Some(fields) => fields,
                None => {
                    let metadata = source
                        .infer_metadata(
                            &self.ctx.state(),
                            SourceInfo {
                                paths: vec![target.location.clone()],
                                lakehouse_table: target.lakehouse_table.clone(),
                                schema: None,
                                constraints: Default::default(),
                                partition_by: vec![],
                                bucket_by: None,
                                sort_order: vec![],
                                options: target.options.clone(),
                                read_case_sensitive: self.config.case_sensitive,
                                snapshot_pins: state.existing_lake_snapshot_pins(),
                            },
                        )
                        .await?;
                    metadata.partition_by.unwrap_or_default()
                }
            };
            let input_schema = target_plan.schema().clone();
            let resolved_target_field_names = Self::get_field_names(&input_schema, state)?;
            let table_name = target.table_name.join(".");
            let predicate = self
                .resolve_lakehouse_truncate_partition_predicate(
                    &table_name,
                    &input_schema,
                    &resolved_target_field_names,
                    &partition_by,
                    partition,
                    state,
                )
                .await?;
            let delete_info = DeleteInfo {
                target_plan,
                target,
                condition: Some(ExprWithSource::new(predicate, None)),
                input_schema,
                resolved_target_field_names,
                case_sensitive: self.config.case_sensitive,
            };
            source
                .plan_row_level_operation(
                    &self.ctx.state(),
                    RowLevelOperation::Delete(Box::new(delete_info)),
                )
                .await?
        };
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

    async fn resolve_file_truncate_partition(
        &self,
        table_name: &str,
        columns: &[sail_common_datafusion::catalog::TableColumnStatus],
        partition_by: &[CatalogPartitionField],
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, Option<String>)>> {
        if partition_by.is_empty() {
            return Err(PlanError::analysis(format!(
                "Operation not allowed: TRUNCATE TABLE on a non-partitioned table `{table_name}` with a partition spec."
            )));
        }
        let mut seen = HashSet::new();
        let mut resolved = Vec::with_capacity(partition.len());
        for (name, value) in partition {
            let col_name: String = name.into();
            let Some(part_field) = partition_by.iter().find(|field| {
                if self.config.case_sensitive {
                    field.column == col_name
                } else {
                    field.column.eq_ignore_ascii_case(&col_name)
                }
            }) else {
                return Err(PlanError::analysis(format!(
                    "`{col_name}` is not a valid partition column in table `{table_name}`."
                )));
            };
            if !seen.insert(part_field.column.to_ascii_lowercase()) {
                return Err(PlanError::analysis(format!(
                    "duplicate partition column `{}` in TRUNCATE TABLE PARTITION",
                    part_field.column
                )));
            }
            let Some(value_expr) = value else {
                return Err(PlanError::invalid(format!(
                    "TRUNCATE TABLE PARTITION requires a value for partition column `{}`",
                    part_field.column
                )));
            };
            let Some(col_status) = columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&part_field.column))
            else {
                return Err(PlanError::internal(format!(
                    "partition column `{}` missing from table schema",
                    part_field.column
                )));
            };
            let scalar = self
                .resolve_static_partition_value(value_expr, &col_status.field(), false, state)
                .await?;
            let hive_val = scalar_to_hive_partition_value(&scalar)?;
            resolved.push((part_field.column.clone(), hive_val));
        }
        Ok(resolved)
    }

    async fn resolve_lakehouse_truncate_partition_predicate(
        &self,
        table_name: &str,
        input_schema: &DFSchema,
        resolved_field_names: &[String],
        partition_by: &[CatalogPartitionField],
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        if partition_by.is_empty() {
            return Err(PlanError::analysis(format!(
                "Operation not allowed: TRUNCATE TABLE on a non-partitioned table `{table_name}` with a partition spec."
            )));
        }
        let mut seen = HashSet::new();
        let mut predicates = Vec::with_capacity(partition.len());
        for (name, value) in partition {
            let col_name: String = name.into();
            let Some(part_field) = partition_by.iter().find(|field| {
                if self.config.case_sensitive {
                    field.column == col_name
                } else {
                    field.column.eq_ignore_ascii_case(&col_name)
                }
            }) else {
                return Err(PlanError::analysis(format!(
                    "`{col_name}` is not a valid partition column in table `{table_name}`."
                )));
            };
            if !matches!(
                part_field.transform.unwrap_or_default(),
                PartitionTransform::Identity
            ) {
                return Err(PlanError::unsupported(format!(
                    "TRUNCATE TABLE PARTITION is only supported on identity partition columns, but `{}` uses transform {:?}",
                    part_field.column, part_field.transform
                )));
            }
            if !seen.insert(part_field.column.to_ascii_lowercase()) {
                return Err(PlanError::analysis(format!(
                    "duplicate partition column `{}` in TRUNCATE TABLE PARTITION",
                    part_field.column
                )));
            }
            let Some(value_expr) = value else {
                return Err(PlanError::invalid(format!(
                    "TRUNCATE TABLE PARTITION requires a value for partition column `{}`",
                    part_field.column
                )));
            };
            let Some((idx, _)) = resolved_field_names.iter().enumerate().find(|(_, fname)| {
                if self.config.case_sensitive {
                    fname.as_str() == part_field.column.as_str()
                } else {
                    fname.eq_ignore_ascii_case(&part_field.column)
                }
            }) else {
                return Err(PlanError::internal(format!(
                    "partition column `{}` missing from table schema",
                    part_field.column
                )));
            };
            let (qualifier, field) = input_schema.qualified_field(idx);
            let scalar = self
                .resolve_static_partition_value(value_expr, field.as_ref(), false, state)
                .await?;
            let col_expr = col(Column::new(qualifier.cloned(), field.name().clone()));
            let condition = if scalar.is_null() {
                col_expr.is_null()
            } else {
                col_expr.eq(lit(scalar))
            };
            predicates.push(condition);
        }
        predicates
            .into_iter()
            .reduce(Expr::and)
            .ok_or_else(|| PlanError::invalid("TRUNCATE TABLE PARTITION requires at least one partition column"))
    }
}

fn scalar_to_hive_partition_value(scalar: &ScalarValue) -> PlanResult<Option<String>> {
    if scalar.is_null() {
        return Ok(None);
    }
    let str_scalar = scalar.cast_to(&DataType::Utf8)?;
    match str_scalar {
        ScalarValue::Utf8(value) => Ok(value),
        _ => Err(PlanError::internal(
            "expected Utf8 scalar when formatting partition value",
        )),
    }
}
