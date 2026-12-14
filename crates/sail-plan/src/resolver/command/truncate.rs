// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::{Column, DFSchema};
use datafusion_expr::{EmptyRelation, Expr, Extension, LogicalPlan, col, lit};
use sail_catalog::command::CatalogCommand;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, PartitionTransform, TableKind, identity_partition_fields,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, DeleteInfo, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::RowLevelOperation;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_data_source::listing::format_partition_scalar_value;
use sail_logical_plan::barrier::BarrierNode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::command::insert::StaticPartitionOperation;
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
        let lookup = match manager
            .find_ddl_temporary_view(&reference, self.config.case_sensitive)
            .await?
        {
            Some(view) => Ok(Arc::new((view, None))),
            None => Self::lookup_catalog_table_or_view(&manager, &reference, state).await,
        };
        let lookup_table = match lookup {
            Ok(lookup) => {
                let status = &lookup.0;
                match &status.kind {
                    TableKind::Table {
                        format,
                        columns,
                        partition_by,
                        properties,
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
                                    properties,
                                    partition,
                                    state,
                                )
                                .await?
                            };
                            return self.resolve_catalog_command(CatalogCommand::TruncateTable {
                                table: canonical_name(),
                                partition: resolved_partition,
                                case_sensitive: self.config.case_sensitive,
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
            Err(CatalogError::NotFound(_, _)) if path_format.is_some() => table,
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::NotSupported(_))
            | Err(error @ CatalogError::InvalidNamespace(_)) => {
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
            // A path write or a second registration can change the partition spec
            // without updating this catalog entry. Delta targets already carry the
            // snapshot's identity columns. Other formats also need the transforms.
            let partition_by = if target.format == "delta" {
                identity_partition_fields(&target.partition_by)
            } else {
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

    fn truncate_column_matches(&self, left: &str, right: &str) -> bool {
        left == right
            || (!self.config.case_sensitive && spark_case_insensitive_name_eq(left, right))
    }

    fn resolve_truncate_partition_field<'a>(
        &self,
        table_name: &str,
        partition_by: &'a [CatalogPartitionField],
        name: &str,
        seen: &mut HashSet<&'a str>,
    ) -> PlanResult<&'a CatalogPartitionField> {
        let mut fields = partition_by
            .iter()
            .filter(|field| self.truncate_column_matches(&field.column, name));
        let Some(field) = fields.next() else {
            return Err(PlanError::analysis(format!(
                "`{name}` is not a valid partition column in table `{table_name}`."
            )));
        };
        if fields.next().is_some() {
            return Err(PlanError::analysis(format!(
                "ambiguous partition column `{name}`"
            )));
        }
        // Resolve case once, then compare the catalog names exactly.
        if !seen.insert(&field.column) {
            return Err(PlanError::analysis(format!(
                "duplicate partition column `{}` in TRUNCATE TABLE PARTITION",
                field.column
            )));
        }
        Ok(field)
    }

    async fn resolve_file_truncate_partition(
        &self,
        table_name: &str,
        columns: &[sail_common_datafusion::catalog::TableColumnStatus],
        partition_by: &[CatalogPartitionField],
        properties: &[(String, String)],
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, Option<String>)>> {
        if partition_by.is_empty() {
            return Err(PlanError::analysis(format!(
                "Operation not allowed: TRUNCATE TABLE on a non-partitioned table `{table_name}` with a partition spec."
            )));
        }
        let partition_time_zone = properties
            .iter()
            .rev()
            .find_map(|(k, v)| {
                k.eq_ignore_ascii_case("option.timeZone")
                    .then_some(v.as_str())
            })
            .unwrap_or(&self.config.session_timezone);
        let mut seen = HashSet::new();
        let mut resolved = Vec::with_capacity(partition.len());
        for (name, value) in partition {
            let part_field = self.resolve_truncate_partition_field(
                table_name,
                partition_by,
                name.as_ref(),
                &mut seen,
            )?;
            let Some(value_expr) = value else {
                return Err(PlanError::invalid(format!(
                    "TRUNCATE TABLE PARTITION requires a value for partition column `{}`",
                    part_field.column
                )));
            };
            let mut matches = columns
                .iter()
                .filter(|c| self.truncate_column_matches(&c.name, &part_field.column));
            let Some(col_status) = matches.next() else {
                return Err(PlanError::internal(format!(
                    "partition column `{}` missing from table schema",
                    part_field.column
                )));
            };
            if matches.next().is_some() {
                return Err(PlanError::analysis(format!(
                    "ambiguous partition column `{}`",
                    part_field.column
                )));
            }
            let field = col_status.field();
            let scalar = self
                .resolve_static_partition_value(
                    value_expr,
                    &field,
                    true,
                    StaticPartitionOperation::Truncate,
                    state,
                )
                .await?;
            let hive_val = if scalar.is_null() {
                None
            } else {
                Some(format_partition_scalar_value(
                    &field,
                    &scalar,
                    Some(partition_time_zone),
                    self.config.ansi_mode,
                )?)
            };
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
            let part_field = self.resolve_truncate_partition_field(
                table_name,
                partition_by,
                name.as_ref(),
                &mut seen,
            )?;
            if !matches!(
                part_field.transform.unwrap_or_default(),
                PartitionTransform::Identity
            ) {
                return Err(PlanError::unsupported(format!(
                    "TRUNCATE TABLE PARTITION is only supported on identity partition columns, but `{}` uses transform {:?}",
                    part_field.column, part_field.transform
                )));
            }
            let Some(value_expr) = value else {
                return Err(PlanError::invalid(format!(
                    "TRUNCATE TABLE PARTITION requires a value for partition column `{}`",
                    part_field.column
                )));
            };
            let (col_expr, leaf_field) = self.resolve_lakehouse_truncate_partition_column(
                input_schema,
                resolved_field_names,
                &part_field.column,
            )?;
            let scalar = self
                .resolve_static_partition_value(
                    value_expr,
                    leaf_field.as_ref(),
                    false,
                    StaticPartitionOperation::Truncate,
                    state,
                )
                .await?;
            let condition = if scalar.is_null() {
                col_expr.is_null()
            } else {
                col_expr.eq(lit(scalar))
            };
            predicates.push(condition);
        }
        predicates.into_iter().reduce(Expr::and).ok_or_else(|| {
            PlanError::invalid("TRUNCATE TABLE PARTITION requires at least one partition column")
        })
    }

    fn resolve_lakehouse_truncate_partition_column(
        &self,
        input_schema: &DFSchema,
        resolved_field_names: &[String],
        column_name: &str,
    ) -> PlanResult<(Expr, Arc<datafusion::arrow::datatypes::Field>)> {
        let mut top_matches = resolved_field_names
            .iter()
            .enumerate()
            .filter(|(_, name)| self.truncate_column_matches(name, column_name));
        if let Some((idx, _)) = top_matches.next() {
            if top_matches.next().is_some() {
                return Err(PlanError::analysis(format!(
                    "ambiguous partition column `{column_name}`"
                )));
            }
            let (qualifier, field) = input_schema.qualified_field(idx);
            let expr = col(Column::new(qualifier.cloned(), field.name().clone()));
            return Ok((expr, Arc::clone(field)));
        }

        // Iceberg identity partitions can reference nested struct fields using
        // dot-separated paths (e.g. `s.part`).
        let mut segments = column_name.split('.');
        let Some(root_name) = segments.next() else {
            return Err(PlanError::internal(format!(
                "partition column `{column_name}` missing from table schema"
            )));
        };
        let rest: Vec<&str> = segments.collect();
        if rest.is_empty() {
            return Err(PlanError::internal(format!(
                "partition column `{column_name}` missing from table schema"
            )));
        }
        let mut root_matches = resolved_field_names
            .iter()
            .enumerate()
            .filter(|(_, name)| self.truncate_column_matches(name, root_name));
        let Some((idx, _)) = root_matches.next() else {
            return Err(PlanError::internal(format!(
                "partition column `{column_name}` missing from table schema"
            )));
        };
        if root_matches.next().is_some() {
            return Err(PlanError::analysis(format!(
                "ambiguous partition column `{column_name}`"
            )));
        }
        let (qualifier, root_field) = input_schema.qualified_field(idx);
        let mut expr = col(Column::new(qualifier.cloned(), root_field.name().clone()));
        let mut current_field = Arc::clone(root_field);
        for segment in rest {
            let datafusion::arrow::datatypes::DataType::Struct(children) =
                current_field.data_type()
            else {
                return Err(PlanError::internal(format!(
                    "partition column `{column_name}` missing from table schema"
                )));
            };
            let mut child_matches = children
                .iter()
                .filter(|child| self.truncate_column_matches(child.name(), segment));
            let Some(child) = child_matches.next() else {
                return Err(PlanError::internal(format!(
                    "partition column `{column_name}` missing from table schema"
                )));
            };
            if child_matches.next().is_some() {
                return Err(PlanError::analysis(format!(
                    "ambiguous partition column `{column_name}`"
                )));
            }
            expr =
                datafusion_functions::core::get_field().call(vec![expr, lit(child.name().clone())]);
            current_field = Arc::clone(child);
        }
        Ok((expr, current_field))
    }
}
