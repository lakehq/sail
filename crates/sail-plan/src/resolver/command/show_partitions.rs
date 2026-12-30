// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::ScalarValue;
use datafusion_expr::LogicalPlan;
use sail_catalog::data_type::hive::CHAR_VARCHAR_TYPE_STRING;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common::utils::hive_partition::{
    DEFAULT_PARTITION_NAME, escape_path_name, get_partition_value_string,
};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, TableColumnStatus, TableKind, resolve_column_index,
    resolve_storage_column_index,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, is_lakehouse_format};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::listing::partition_write::binary_partition_string;
use sail_data_source::listing::{
    cast_catalog_partition_value_for_field, cast_interval_partition_value,
    format_partition_scalar_value,
};
use sail_sql_analyzer::data_type::parse_data_type;
use url::Url;

use super::delta::is_delta_format;
use crate::config::StoreAssignmentPolicy;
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
                    let is_explicit_path = path.as_ref().contains(['/', '\\'])
                        || Url::parse(path.as_ref()).is_ok_and(|url| !url.cannot_be_a_base());
                    (normalized, is_explicit_path)
                })
            }
            _ => None,
        };
        if let Some((ref format, true)) = path_format {
            return if is_delta_format(format) {
                self.resolve_delta_show_partitions(table, partition, state, None)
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
                let (status, resolved) = lookup.as_ref();
                match &status.kind {
                    TableKind::Table {
                        format,
                        columns,
                        partition_by,
                        ..
                    } => {
                        // Use the requested catalog identity even if a resource link
                        // returned the target table's name in its metadata.
                        let catalog_table =
                            resolved.as_ref().map_or(reference.as_slice(), |table| {
                                table.execution.catalog_table.as_slice()
                            });
                        if is_delta_format(format) {
                            // Qualify a database named after a data source to avoid a path scan.
                            return self
                                .resolve_delta_show_partitions(
                                    catalog_table.to_vec().into(),
                                    partition,
                                    state,
                                    None,
                                )
                                .await;
                        }
                        if is_lakehouse_format(format) {
                            return Err(PlanError::unsupported(format!(
                                "SHOW PARTITIONS is not supported for {format} tables"
                            )));
                        }
                        self.resolve_catalog_show_partitions(
                            &manager,
                            catalog_table,
                            columns,
                            partition_by,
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
                    self.resolve_delta_show_partitions(table, partition, state, None)
                        .await
                }
                Some((format, _)) => Err(PlanError::unsupported(format!(
                    "SHOW PARTITIONS is not supported for {format} tables"
                ))),
                None => Err(error.into()),
            },
            Err(error)
                if path_format
                    .as_ref()
                    .is_some_and(|(format, _)| is_delta_format(format)) =>
            {
                // A bare Delta path can also name a catalog table. Keep the catalog
                // error only if there is no Delta table at that path.
                self.resolve_delta_show_partitions(table, partition, state, Some(error))
                    .await
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn resolve_catalog_show_partitions(
        &self,
        manager: &CatalogManager,
        catalog_table: &[String],
        columns: &[TableColumnStatus],
        partition_by: &[CatalogPartitionField],
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let display_name = catalog_table.join(".");
        if partition_by.is_empty() {
            return Err(PlanError::analysis(format!(
                "[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY] SHOW PARTITIONS is not allowed on a table that is not partitioned: {display_name}"
            )));
        }

        // HMS folds key names to lower case. Spark retains the original spelling
        // in the table schema and uses it for both display and SQL resolution.
        let partition_columns = partition_by
            .iter()
            .map(|key| {
                resolve_storage_column_index(
                    columns.iter().map(|c| c.name.as_str()),
                    &key.column,
                    false,
                )
                .map(|index| columns[index].field())
                .ok_or_else(|| {
                    PlanError::internal(format!(
                        "partition column `{}` missing from table schema",
                        key.column
                    ))
                })
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let case_sensitive = self.config.case_sensitive;
        let mut filter_values: Vec<Option<String>> = vec![None; partition_columns.len()];
        for (name, value) in partition {
            let requested = name.as_ref();
            let Some(index) = resolve_column_index(
                partition_columns.iter().map(|c| c.name().as_str()),
                requested,
                case_sensitive,
            )?
            else {
                return Err(PlanError::analysis(format!(
                    "[PARTITIONS_NOT_FOUND] Non-partitioning column `{requested}` is specified for SHOW PARTITIONS on table `{display_name}`"
                )));
            };
            let field = &partition_columns[index];
            let canonical_col = field.name();
            if filter_values[index].is_some() {
                return Err(PlanError::analysis(format!(
                    "[DUPLICATE_KEY] Duplicate partition column `{canonical_col}`"
                )));
            }
            let Some(value_expr) = value else {
                return Err(PlanError::invalid(format!(
                    "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{canonical_col}`"
                )));
            };
            let literal = match value_expr {
                // Binary literals use the same replacement characters as Hive directory names.
                spec::Expr::Literal(spec::Literal::Binary { value: Some(bytes) }) => {
                    ScalarValue::Utf8(Some(binary_partition_string(&bytes).into_owned()))
                }
                expr => self.resolve_partition_literal(expr, field, state).await?,
            };
            filter_values[index] = Some(self.normalize_show_partition_value(field, literal)?);
        }

        let Some(partitions) = manager
            .list_file_partition_values(catalog_table, &partition_columns, &filter_values)
            .await?
        else {
            return Err(PlanError::unsupported(
                "SHOW PARTITIONS requires a Delta table or a catalog that tracks file partitions",
            ));
        };

        let mut rows = Vec::with_capacity(partitions.len());
        for values in partitions {
            if values.len() != partition_columns.len() {
                return Err(PlanError::invalid(
                    "catalog partition value count does not match its columns",
                ));
            }
            if !filter_values
                .iter()
                .zip(&values)
                .all(|(expected, actual)| expected.as_ref().is_none_or(|v| v == actual))
            {
                continue;
            }
            let formatted = partition_columns
                .iter()
                .zip(&values)
                .map(|(col, val)| {
                    format!(
                        "{}={}",
                        escape_path_name(col.name()),
                        get_partition_value_string(Some(val.as_str()))
                    )
                })
                .collect::<Vec<_>>()
                .join("/");
            rows.push(formatted);
        }
        // Spark sorts the escaped names by JVM string order.
        rows.sort_unstable_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));

        let schema = Arc::new(Schema::new(vec![Field::new(
            "partition",
            DataType::Utf8,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(StringArray::from_iter_values(rows))])?;
        Ok(self.ctx.read_batch(batch)?.into_unoptimized_plan())
    }

    fn normalize_show_partition_value(
        &self,
        field: &Field,
        literal: ScalarValue,
    ) -> PlanResult<String> {
        let text = match literal {
            ScalarValue::Utf8(Some(text))
            | ScalarValue::Utf8View(Some(text))
            | ScalarValue::LargeUtf8(Some(text)) => text,
            value if value.is_null() => return Ok(DEFAULT_PARTITION_NAME.to_string()),
            _ => return Err(PlanError::internal("expected a string partition literal")),
        };
        if text == DEFAULT_PARTITION_NAME {
            return Ok(text);
        }
        // Spark's legacy CHAR/VARCHAR mode bypasses all partition type checks.
        // Skipping ordinary casts still leaves CHAR padding and width checks in place.
        if self.config.legacy_char_varchar_as_string
            || self.config.legacy_skip_type_validation_on_alter_partition
            || field.data_type().is_string()
            || field.data_type().is_binary()
        {
            let text =
                if field.data_type().is_string() && !self.config.legacy_char_varchar_as_string {
                    normalize_partition_string(field, text)?
                } else {
                    text
                };
            if text.is_empty() {
                return Err(PlanError::analysis(format!(
                    "[INVALID_PARTITION_SPEC] Partition column {} cannot have an empty string value",
                    field.name()
                )));
            }
            return Ok(text);
        }
        // SHOW matches registered names. Both casts use the session zone, even
        // when the writer generated partition names in a different time zone.
        let zone = &self.config.session_timezone;
        let strict = self.config.store_assignment_policy != StoreAssignmentPolicy::Legacy;
        let scalar = match field.data_type() {
            DataType::Interval(_) | DataType::Duration(_) => {
                cast_interval_partition_value(&text, field)
            }
            _ => cast_catalog_partition_value_for_field(text, field, strict, zone),
        }
        .map_err(|e| PlanError::invalid(format!("[CAST_INVALID_INPUT] {e}")))?;
        if scalar.is_null() {
            return Ok(DEFAULT_PARTITION_NAME.to_string());
        }
        Ok(format_partition_scalar_value(
            field,
            &scalar,
            Some(zone),
            self.config.ansi_mode,
        )?)
    }
}

fn normalize_partition_string(field: &Field, mut text: String) -> PlanResult<String> {
    let Some(raw) = field.metadata().get(CHAR_VARCHAR_TYPE_STRING) else {
        return Ok(text);
    };
    // Bound padding by HiveChar and HiveVarchar limits before allocating.
    let (length, pad) = match parse_data_type(raw) {
        Ok(spec::DataType::ConfiguredUtf8 {
            utf8_type: spec::Utf8Type::Char { length },
        }) if (1..=255).contains(&length) => (length as usize, true),
        Ok(spec::DataType::ConfiguredUtf8 {
            utf8_type: spec::Utf8Type::VarChar { length },
        }) if (1..=65_535).contains(&length) => (length as usize, false),
        _ => {
            return Err(PlanError::analysis(format!(
                "Invalid Hive partition type {raw} for column {}",
                field.name()
            )));
        }
    };
    let count = text.chars().count();
    if count > length {
        let end = text
            .char_indices()
            .nth(length)
            .map_or(text.len(), |(i, _)| i);
        if !text[end..].bytes().all(|b| b == b' ') {
            return Err(PlanError::analysis(format!(
                "[EXCEED_LIMIT_LENGTH] Exceeds char/varchar type length limitation: {length}"
            )));
        }
        text.truncate(end);
    } else if pad {
        text.extend(std::iter::repeat_n(' ', length - count));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
    use datafusion::prelude::SessionContext;
    use datafusion_common::ScalarValue;
    use sail_common_datafusion::metadata::SPARK_TIME_PRECISION_METADATA_KEY;

    use crate::config::PlanConfig;
    use crate::error::PlanResult;
    use crate::resolver::PlanResolver;

    #[test]
    fn normalize_show_partition_value_truncates_sub_unit_time_precision() -> PlanResult<()> {
        let ctx = SessionContext::new();
        let resolver = PlanResolver::new(&ctx, Arc::new(PlanConfig::new()?));
        for (unit, prec, input, expected) in [
            (TimeUnit::Microsecond, "2", "12:34:56.789123", "12:34:56.78"),
            (
                TimeUnit::Nanosecond,
                "7",
                "12:34:56.123456789",
                "12:34:56.1234567",
            ),
        ] {
            let field =
                Field::new("pt", DataType::Time64(unit), true).with_metadata(HashMap::from([(
                    SPARK_TIME_PRECISION_METADATA_KEY.to_string(),
                    prec.to_string(),
                )]));
            let formatted = resolver.normalize_show_partition_value(
                &field,
                ScalarValue::Utf8(Some(input.to_string())),
            )?;
            assert_eq!(formatted, expected);
        }
        Ok(())
    }
}
