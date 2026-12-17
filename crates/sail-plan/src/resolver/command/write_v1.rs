// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::LogicalPlan;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::datasource::{OptionLayer, find_write_option};
use sail_common_datafusion::extension::SessionExtensionAccessor;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::command::write::{
    WriteColumnMatch, WriteMode, WritePlanBuilder, WriteTarget, same_write_location,
};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Resolves the write operation for the Spark DataFrameWriter v1 API.
    pub(super) async fn resolve_command_write(
        &self,
        write: spec::Write,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::{SaveMode, SaveType, TableSaveMethod};

        let spec::Write {
            input,
            source,
            save_type,
            mode,
            sort_columns,
            partitioning_columns,
            clustering_columns,
            bucket_by,
            options,
        } = write;

        let replace_where = options.iter().find_map(|(k, v)| {
            if k.eq_ignore_ascii_case("replaceWhere") || k.eq_ignore_ascii_case("replace_where") {
                Some(v.clone())
            } else {
                None
            }
        });

        let replace_matching = if matches!(mode, Some(SaveMode::Overwrite)) {
            parse_replace_matching(&options, replace_where.is_some(), true)?
        } else {
            None
        };
        let input = if matches!(&replace_matching, Some(WriteMode::ReplaceOn(_)))
            && matches!(
                &save_type,
                SaveType::Table {
                    save_method: TableSaveMethod::InsertInto,
                    ..
                }
            ) {
            self.resolve_query_plan(*input, state).await?
        } else {
            self.resolve_write_input(*input, state).await?
        };
        let clustering_columns = self.resolve_write_cluster_by_columns(clustering_columns)?;

        let partition_by = self.resolve_write_partition_by_expressions(partitioning_columns)?;
        let is_delta_source = source
            .as_deref()
            .map(|s| s.eq_ignore_ascii_case("delta"))
            .unwrap_or_else(|| {
                self.config
                    .default_table_file_format
                    .eq_ignore_ascii_case("delta")
            });
        // Delta path writes parse replaceOn before checking the save mode
        // or table existence. Append still inserts without matching rows.
        if is_delta_source
            && matches!(save_type, SaveType::Path(_) | SaveType::Sink)
            && !matches!(mode, Some(SaveMode::Overwrite))
            && let Some((_, value)) = options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("replaceOn"))
        {
            parse_replace_on_expression(value)?;
        }
        let mut builder = WritePlanBuilder::new()
            .with_partition_by(partition_by)
            .with_bucket_by(bucket_by)
            .with_sort_by(sort_columns)
            .with_cluster_by(clustering_columns)
            .with_options(options);
        if let Some(source) = source {
            builder = builder.with_format(source);
        }
        let to_write_mode = |mode: Option<SaveMode>,
                             replace_matching: Option<WriteMode>|
         -> PlanResult<WriteMode> {
            let write_mode = match mode {
                Some(SaveMode::ErrorIfExists) | None => WriteMode::ErrorIfExists,
                Some(SaveMode::IgnoreIfExists) => WriteMode::IgnoreIfExists,
                Some(SaveMode::Append) => WriteMode::Append {
                    error_if_absent: false,
                },
                Some(SaveMode::Overwrite) => match (replace_matching, &replace_where) {
                    (Some(mode), _) => mode,
                    (_, Some(replace_where)) => WriteMode::truncate_where(replace_where.clone())?,
                    (None, None) => WriteMode::Replace {
                        error_if_absent: false,
                    },
                },
            };
            Ok(write_mode)
        };

        match save_type {
            SaveType::Path(location) => {
                let mode = to_write_mode(mode, replace_matching)?;
                builder = builder
                    .with_target(WriteTarget::DataSource)
                    .with_mode(mode)
                    .with_options(vec![("path".to_string(), location)]);
            }
            SaveType::Sink => {
                let mode = to_write_mode(mode, replace_matching)?;
                // Any "path" option supplied by the user (e.g. via
                // df.write.format(...).option("path", path).save()) remains in
                // options and is picked up by WriteTarget::DataSource.
                builder = builder.with_target(WriteTarget::DataSource).with_mode(mode);
            }
            SaveType::Table {
                table,
                save_method: TableSaveMethod::SaveAsTable,
            } => match mode {
                Some(SaveMode::ErrorIfExists) | None => {
                    builder = builder
                        .with_target(WriteTarget::Table {
                            table,
                            column_match: WriteColumnMatch::ByName,
                        })
                        .with_mode(WriteMode::ErrorIfExists);
                }
                Some(SaveMode::IgnoreIfExists) => {
                    builder = builder
                        .with_target(WriteTarget::Table {
                            table,
                            column_match: WriteColumnMatch::ByName,
                        })
                        .with_mode(WriteMode::IgnoreIfExists);
                }
                Some(SaveMode::Append) => {
                    builder = builder
                        .with_target(WriteTarget::Table {
                            table,
                            column_match: WriteColumnMatch::ByName,
                        })
                        .with_mode(WriteMode::Append {
                            error_if_absent: false,
                        });
                }
                Some(SaveMode::Overwrite) => {
                    if let Some(mode) = replace_matching {
                        if is_delta_source
                            && let Some(path) = self
                                .ctx
                                .extension::<CatalogManager>()?
                                .delta_table_path(table.parts())
                                .await?
                        {
                            if let Some(requested) = find_write_option(&builder.options, "path")
                                && !same_write_location("delta", requested, path)?
                            {
                                return Err(PlanError::invalid(format!(
                                    "[DELTA_AMBIGUOUS_PATHS_IN_CREATE_TABLE] Cannot specify conflicting paths `{path}` and `{requested}`"
                                )));
                            }
                            builder = builder
                                .with_target(WriteTarget::DataSource)
                                .with_format("delta".to_string())
                                .with_mode(mode)
                                .with_options(vec![("path".to_string(), path.to_string())]);
                        } else {
                            builder = builder
                                .with_target(WriteTarget::Table {
                                    table,
                                    column_match: WriteColumnMatch::ByName,
                                })
                                .with_mode(mode);
                        }
                    } else {
                        builder = builder
                            .with_target(WriteTarget::Table {
                                table,
                                column_match: WriteColumnMatch::ByName,
                            })
                            .with_mode(WriteMode::SaveAsTableOverwrite { replace_where });
                    }
                }
            },
            SaveType::Table {
                table,
                save_method: TableSaveMethod::InsertInto,
            } => {
                let mode = match mode {
                    Some(SaveMode::Overwrite) => replace_matching.unwrap_or(WriteMode::Truncate),
                    _ => WriteMode::Append {
                        error_if_absent: true,
                    },
                };
                if mode.is_replace_matching()
                    && let Some(path) = self
                        .ctx
                        .extension::<CatalogManager>()?
                        .delta_table_path(table.parts())
                        .await?
                {
                    return Box::pin(self.resolve_insert_into_delta_path(
                        input,
                        path,
                        mode,
                        vec![],
                        WriteColumnMatch::ByPosition,
                        builder,
                        state,
                    ))
                    .await;
                }
                builder = builder
                    .with_target(WriteTarget::Table {
                        table,
                        column_match: WriteColumnMatch::ByPosition,
                    })
                    .with_mode(mode);
            }
        };
        Box::pin(self.resolve_write_with_builder(input, builder, state)).await
    }
}

pub(super) fn parse_replace_using_column_names(
    options: &[OptionLayer],
) -> PlanResult<Option<Vec<String>>> {
    let Some(value) = find_write_option(options, "replaceUsing") else {
        return Ok(None);
    };
    parse_replace_using_columns(value).map(Some)
}

pub(super) fn parse_replace_matching_option_layers(
    options: &[OptionLayer],
    is_overwrite: bool,
) -> PlanResult<Option<WriteMode>> {
    let replace_where = find_write_option(options, "replaceWhere").is_some()
        || find_write_option(options, "replace_where").is_some();
    parse_replace_matching_with_lookup(
        |key| find_write_option(options, key),
        replace_where,
        is_overwrite,
    )
}

fn parse_replace_matching(
    options: &[(String, String)],
    replace_where: bool,
    is_overwrite: bool,
) -> PlanResult<Option<WriteMode>> {
    let option = |key: &str| {
        options
            .iter()
            .rev()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.as_str())
    };
    parse_replace_matching_with_lookup(option, replace_where, is_overwrite)
}

fn parse_replace_matching_with_lookup<'a>(
    option: impl Fn(&str) -> Option<&'a str>,
    replace_where: bool,
    is_overwrite: bool,
) -> PlanResult<Option<WriteMode>> {
    let using = option("replaceUsing");
    let on = option("replaceOn");
    if using.is_none() && on.is_none() {
        return Ok(None);
    }
    if replace_where {
        return Err(PlanError::invalid(
            "[DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceWhere and replaceUsing or replaceOn",
        ));
    }
    if (using.is_some() && on.is_some())
        || (is_overwrite
            && ["overwriteSchema", "overwrite_schema"]
                .iter()
                .any(|key| option(key).is_some_and(|v| v.eq_ignore_ascii_case("true"))))
    {
        return Err(PlanError::invalid(
            "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing, replaceOn or overwriteSchema",
        ));
    }
    if ["dataChange", "data_change"]
        .iter()
        .any(|key| option(key).is_some_and(|v| v.eq_ignore_ascii_case("false")))
    {
        return Err(PlanError::invalid(
            "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing or replaceOn with dataChange=false",
        ));
    }
    if ["partitionOverwriteMode", "partition_overwrite_mode"]
        .iter()
        .any(|key| option(key).is_some())
    {
        return Err(PlanError::invalid(
            "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceUsing or replaceOn with partitionOverwriteMode",
        ));
    }
    if let Some(value) = using {
        return Ok(Some(WriteMode::ReplaceUsing {
            columns: parse_replace_using_columns(value)?,
            source_keys: vec![],
        }));
    }
    // Append ignores the matching condition after checking option compatibility.
    let Some(value) = on.filter(|_| is_overwrite) else {
        return Ok(None);
    };
    let expr = parse_replace_on_expression(value)?;
    Ok(Some(WriteMode::ReplaceOn(
        super::write::ReplaceOn::Unresolved {
            condition: Box::new(spec::ExprWithSource {
                expr,
                source: Some(value.to_string()),
            }),
            target_alias: option("targetAlias").map(str::to_owned),
        },
    )))
}

fn parse_replace_on_expression(value: &str) -> PlanResult<spec::Expr> {
    sail_sql_analyzer::parser::parse_replace_on_expression(value)
        .and_then(sail_sql_analyzer::expression::from_ast_expression)
        .map_err(|e| PlanError::invalid(format!("invalid replaceOn expression: {value} ({e})")))
}

fn parse_replace_using_columns(value: &str) -> PlanResult<Vec<String>> {
    let mut columns = Vec::new();
    for name in value.split(',').map(str::trim) {
        if name.is_empty() {
            return Err(PlanError::invalid(
                "[DELTA_ILLEGAL_OPTION.NO_EMPTY_COLUMN_NAMES] replaceUsing requires non-empty column names",
            ));
        }
        for part in name.split('.') {
            // A leading digit is allowed unless the token is a numeric literal.
            let digit_identifier_ok = !part.starts_with(|c: char| c.is_ascii_digit())
                || matches!(
                    sail_sql_analyzer::parser::parse_expression(part)
                        .and_then(sail_sql_analyzer::expression::from_ast_expression),
                    Ok(spec::Expr::UnresolvedAttribute { .. })
                );
            if part.is_empty()
                || !part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || !digit_identifier_ok
            {
                return Err(PlanError::analysis(format!(
                    "[INVALID_IDENTIFIER] Invalid replaceUsing column `{name}`"
                )));
            }
        }
        if !columns.iter().any(|c| c == name) {
            columns.push(name.to_string());
        }
    }
    Ok(columns)
}
