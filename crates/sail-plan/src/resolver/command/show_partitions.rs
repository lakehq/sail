// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion_expr::LogicalPlan;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common::utils::hive_partition::{
    DEFAULT_PARTITION_NAME, escape_path_name, get_partition_value_string,
};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, TableColumnStatus, TableKind, TableStatus,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, is_lakehouse_format};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::listing::format_partition_scalar_value;
use url::Url;

use super::delta::is_delta_format;
use super::insert::StaticPartitionOperation;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_show_partitions(
        &self,
        table: spec::ObjectName,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let path_format = match table.parts() {
            [format, path] => {
                let normalized = format.as_ref().to_ascii_lowercase();
                registry.get_lake_source(&normalized).ok().map(|_| {
                    let is_explicit_path = Path::new(path.as_ref()).is_absolute()
                        || Url::parse(path.as_ref()).is_ok_and(|url| !url.cannot_be_a_base());
                    (normalized, is_explicit_path)
                })
            }
            _ => None,
        };
        if let Some((ref format, true)) = path_format {
            return if is_delta_format(format) {
                self.resolve_delta_show_partitions(table, partition, state)
                    .await
            } else {
                Err(PlanError::unsupported(format!(
                    "SHOW PARTITIONS is not supported for {format} tables"
                )))
            };
        }

        let manager = self.ctx.extension::<CatalogManager>()?;
        let reference: Vec<String> = table.clone().into();
        // Resolve views before path tables, including temporary views shadowing catalog tables.
        let lookup = match manager
            .find_ddl_temporary_view(&reference, self.config.case_sensitive)
            .await?
        {
            Some(view) => Ok(Arc::new((view, None))),
            None => Self::lookup_catalog_table_or_view(&manager, &reference, state).await,
        };
        match lookup {
            Ok(lookup) => {
                let (status, _) = lookup.as_ref();
                match &status.kind {
                    TableKind::Table {
                        format,
                        columns,
                        partition_by,
                        properties,
                        ..
                    } => {
                        if is_delta_format(format) {
                            return self
                                .resolve_delta_show_partitions(table, partition, state)
                                .await;
                        }
                        if is_lakehouse_format(format) {
                            return Err(PlanError::unsupported(format!(
                                "SHOW PARTITIONS is not supported for {format} tables"
                            )));
                        }
                        self.resolve_catalog_show_partitions(
                            &manager,
                            status,
                            columns,
                            partition_by,
                            properties,
                            partition,
                            state,
                        )
                        .await
                    }
                    _ => Err(PlanError::analysis(format!(
                        "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'SHOW PARTITIONS' expects a table but `{}` is a view.",
                        status.name
                    ))),
                }
            }
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::InvalidNamespace(_))
            | Err(error @ CatalogError::NotSupported(_)) => match path_format {
                Some((ref format, _)) if is_delta_format(format) => {
                    self.resolve_delta_show_partitions(table, partition, state)
                        .await
                }
                Some((format, _)) => Err(PlanError::unsupported(format!(
                    "SHOW PARTITIONS is not supported for {format} tables"
                ))),
                None => Err(error.into()),
            },
            Err(error) => Err(error.into()),
        }
    }

    async fn resolve_catalog_show_partitions(
        &self,
        manager: &CatalogManager,
        status: &TableStatus,
        columns: &[TableColumnStatus],
        partition_by: &[CatalogPartitionField],
        properties: &[(String, String)],
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let catalog_table: Vec<String> = status
            .catalog
            .clone()
            .into_iter()
            .chain(status.database.clone())
            .chain(std::iter::once(status.name.clone()))
            .collect();
        let display_name = catalog_table.join(".");
        if partition_by.is_empty() {
            return Err(PlanError::analysis(format!(
                "[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY] SHOW PARTITIONS is not allowed on a table that is not partitioned: {display_name}"
            )));
        }

        let partition_columns: Vec<&str> = partition_by.iter().map(|f| f.column.as_str()).collect();
        let partition_time_zone = properties
            .iter()
            .rev()
            .find_map(|(k, v)| {
                k.eq_ignore_ascii_case("option.timeZone")
                    .then_some(v.as_str())
            })
            .unwrap_or(&self.config.session_timezone);
        let column_matches = |left: &str, right: &str| {
            left == right
                || (!self.config.case_sensitive && spark_case_insensitive_name_eq(left, right))
        };

        let mut filter_values: Vec<Option<String>> = vec![None; partition_columns.len()];
        let mut seen = HashSet::new();
        for (name, value) in partition {
            let requested = name.as_ref();
            let mut matched = partition_columns
                .iter()
                .enumerate()
                .filter(|(_, col)| column_matches(col, requested));
            let Some((index, &canonical_col)) = matched.next() else {
                return Err(PlanError::analysis(format!(
                    "[PARTITIONS_NOT_FOUND] Non-partitioning column `{requested}` is specified for SHOW PARTITIONS on table `{display_name}`"
                )));
            };
            if matched.next().is_some() {
                return Err(PlanError::analysis(format!(
                    "ambiguous partition column `{requested}`"
                )));
            }
            if !seen.insert(canonical_col) {
                return Err(PlanError::analysis(format!(
                    "[DUPLICATE_KEY] Duplicate partition column `{canonical_col}`"
                )));
            }
            let Some(value_expr) = value else {
                return Err(PlanError::invalid(format!(
                    "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{canonical_col}`"
                )));
            };
            let mut col_matches = columns
                .iter()
                .filter(|c| column_matches(&c.name, canonical_col));
            let Some(col_status) = col_matches.next() else {
                return Err(PlanError::internal(format!(
                    "partition column `{canonical_col}` missing from table schema"
                )));
            };
            if col_matches.next().is_some() {
                return Err(PlanError::analysis(format!(
                    "ambiguous partition column `{canonical_col}`"
                )));
            }
            let field = col_status.field();
            let scalar = self
                .resolve_static_partition_value(
                    value_expr,
                    &field,
                    true,
                    StaticPartitionOperation::ShowPartitions,
                    state,
                )
                .await?;
            let formatted = if scalar.is_null() {
                DEFAULT_PARTITION_NAME.to_string()
            } else {
                format_partition_scalar_value(
                    &field,
                    &scalar,
                    Some(partition_time_zone),
                    self.config.ansi_mode,
                )?
            };
            filter_values[index] = Some(formatted);
        }

        let Some(partitions) = manager
            .list_file_partitions(&catalog_table, &filter_values)
            .await?
        else {
            return Err(PlanError::unsupported(
                "SHOW PARTITIONS requires a Delta table or a catalog that tracks file partitions",
            ));
        };

        let mut rows = Vec::with_capacity(partitions.len());
        for partition in partitions {
            if partition.values.len() != partition_columns.len() {
                return Err(PlanError::invalid(
                    "catalog partition value count does not match its columns",
                ));
            }
            if !filter_values
                .iter()
                .zip(&partition.values)
                .all(|(expected, actual)| expected.as_ref().is_none_or(|v| v == actual))
            {
                continue;
            }
            let formatted = partition_columns
                .iter()
                .zip(&partition.values)
                .map(|(col, val)| {
                    format!(
                        "{}={}",
                        escape_path_name(col),
                        get_partition_value_string(Some(val.as_str()))
                    )
                })
                .collect::<Vec<_>>()
                .join("/");
            rows.push(formatted);
        }
        rows.sort();

        let schema = Arc::new(Schema::new(vec![Field::new(
            "partition",
            DataType::Utf8,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from_iter_values(rows))])?;
        Ok(self.ctx.read_batch(batch)?.into_unoptimized_plan())
    }
}
