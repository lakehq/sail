// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::expr::{FieldMetadata, Sort};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, Operator,
    Projection, ScalarUDF, col, lit, when,
};
use sail_catalog::command::CatalogCommand;
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::LakehouseCreateRequest;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    CatalogPartitionField, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
    PartitionTransform,
};
use sail_common::spec::{self, DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableSort, LakehouseExecutionContext, LakehouseOperation,
    TableColumnStatus, TableKind,
};
use sail_common_datafusion::column_features::{
    ColumnFeatures, ColumnFeaturesBuilder, SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY,
};
use sail_common_datafusion::datasource::{
    BucketBy, DataSourceRegistry, OptionLayer, SinkInfo, SinkMode, SourceInfo, find_path_in_options,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::rename::logical_plan::rename_logical_plan;
use sail_common_datafusion::rename::schema::rename_schema;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_data_source::parse_absolute_directory_url;
use sail_function::scalar::datetime::timestamp_cast::session_wall_clock;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_logical_plan::barrier::BarrierNode;

use super::delta::parse_delta_generation_expr;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::data_type::is_orderable_field;
use crate::resolver::state::PlanResolverState;
use crate::shared_cte::exists_in_plan_or_cte_definitions;

/// The write modes for all targets.
///
/// The modes are classified based on the action to take when the target exists or
/// does not exist. More modes can be added if additional actions are required.
/// If the target does not exist, the action is usually either "creating the target
/// and writing the data" or "returning an error". If the target exists, the actions
/// are more diverse.
///
/// We avoid using terms such as "overwrite" since it has different semantics
/// in different APIs, so we introduce more specific terms such as "replace"
/// and "truncate" instead.
pub(super) enum WriteMode {
    /// If the target exists, return an error.
    /// If the target does not exist, create the target and write the data.
    ErrorIfExists,
    /// If the target exists, skip the write operation.
    /// If the target does not exist, create the target and write the data.
    IgnoreIfExists,
    /// If the target exists, add the data to the target.
    /// If the target does not exist, return an error if `error_if_absent` is true,
    /// or create the target and write the data if `error_if_absent` is false.
    ///
    /// The data must have compatible schema if the target exists.
    Append { error_if_absent: bool },
    /// If the target exists, remove and recreate the target and write the data.
    /// If the target does not exist, return an error if `error_if_absent` is true,
    /// or create the target and write the data if `error_if_absent` is false.
    ///
    /// The data can have incompatible schema even if the target exists.
    Replace { error_if_absent: bool },
    /// V1 saveAsTable overwrite, normalized after looking up the existing provider.
    /// Only an existing Delta table with a compatible provider uses `replace_where`.
    SaveAsTableOverwrite { replace_where: Option<String> },
    /// If the target exists, remove all data and write the data.
    /// If the target does not exist, return an error.
    ///
    /// This is different from [`Self::Replace`] since the existing target is not removed and
    /// recreated.
    /// The data must have compatible schema if the target exists.
    Truncate,
    /// If the target exists, remove all data matching the condition and add the data.
    /// If the target does not exist, return an error.
    ///
    /// The data must have compatible schema if the target exists.
    TruncateIf {
        condition: Box<spec::ExprWithSource>,
    },
    /// If the target exists, remove all data from partitions that overlap with the data to write,
    /// and then add the data.
    /// If the target does not exist, return an error.
    ///
    /// The data must have compatible schema if the target exists.
    TruncatePartitions,
}

impl WriteMode {
    pub(super) fn truncate_where(replace_where: String) -> PlanResult<Self> {
        let invalid = |e| {
            PlanError::invalid(format!(
                "invalid replaceWhere expression: {replace_where} ({e})"
            ))
        };
        let ast = sail_sql_analyzer::parser::parse_expression(&replace_where)
            .map_err(|e| invalid(e.to_string()))?;
        let expr = sail_sql_analyzer::expression::from_ast_expression(ast)
            .map_err(|e| invalid(e.to_string()))?;
        Ok(Self::TruncateIf {
            condition: Box::new(spec::ExprWithSource {
                expr,
                source: Some(replace_where),
            }),
        })
    }
}

pub(super) enum WriteTarget {
    DataSource,
    Table {
        table: spec::ObjectName,
        column_match: WriteColumnMatch,
    },
}

#[expect(clippy::enum_variant_names)]
pub(super) enum WriteColumnMatch {
    ByPosition,
    ByName,
    ByColumns { columns: Vec<spec::Identifier> },
}

/// A unified logical plan builder for all write or insert operations.
pub(super) struct WritePlanBuilder {
    target: Option<WriteTarget>,
    mode: Option<WriteMode>,
    format: Option<String>,
    partition_by: Vec<CatalogPartitionField>,
    insert_partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
    bucket_by: Option<spec::SaveBucketBy>,
    sort_by: Vec<spec::SortOrder>,
    cluster_by: Vec<spec::ObjectName>,
    options: Vec<Vec<(String, String)>>,
    table_properties: Vec<(String, String)>,
    table_comment: Option<String>,
    table_is_external: bool,
    sql_insert: bool,
    identity_columns_to_track: Vec<String>,
}

impl WritePlanBuilder {
    /// Creates an empty write plan builder.
    pub fn new() -> Self {
        Self {
            target: None,
            mode: None,
            format: None,
            partition_by: vec![],
            insert_partition: vec![],
            bucket_by: None,
            sort_by: vec![],
            cluster_by: vec![],
            options: vec![],
            table_properties: vec![],
            table_comment: None,
            table_is_external: false,
            sql_insert: false,
            identity_columns_to_track: Vec::new(),
        }
    }

    pub fn with_identity_columns_to_track(mut self, columns: Vec<String>) -> Self {
        self.identity_columns_to_track = columns;
        self
    }

    pub fn with_sql_insert(mut self) -> Self {
        self.sql_insert = true;
        self
    }

    /// Sets the write target for the builder.
    pub fn with_target(mut self, target: WriteTarget) -> Self {
        self.target = Some(target);
        self
    }

    /// Sets the write mode for the builder.
    pub fn with_mode(mut self, mode: WriteMode) -> Self {
        self.mode = Some(mode);
        self
    }

    /// Sets the output format for the builder.
    pub fn with_format(mut self, format: String) -> Self {
        self.format = Some(format);
        self
    }

    /// Sets the partitioning fields for the builder.
    pub fn with_partition_by(mut self, partition_by: Vec<CatalogPartitionField>) -> Self {
        self.partition_by = partition_by;
        self
    }

    /// Sets the INSERT partition clause to resolve against the target metadata.
    pub fn with_insert_partition(
        mut self,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
    ) -> Self {
        self.insert_partition = partition;
        self
    }

    pub fn with_bucket_by(mut self, bucket_by: Option<spec::SaveBucketBy>) -> Self {
        self.bucket_by = bucket_by;
        self
    }

    pub fn with_sort_by(mut self, sort_by: Vec<spec::SortOrder>) -> Self {
        self.sort_by = sort_by;
        self
    }

    pub fn with_cluster_by(mut self, cluster_by: Vec<spec::ObjectName>) -> Self {
        self.cluster_by = cluster_by;
        self
    }

    /// Appends a set of write options to the builder.
    pub fn with_options(mut self, options: Vec<(String, String)>) -> Self {
        self.options.push(options);
        self
    }

    /// Sets the table properties to apply when creating the target table.
    pub fn with_table_properties(mut self, properties: Vec<(String, String)>) -> Self {
        self.table_properties = properties;
        self
    }

    pub fn with_table_comment(mut self, comment: Option<String>) -> Self {
        self.table_comment = comment;
        self
    }

    pub fn with_table_is_external(mut self, is_external: bool) -> Self {
        self.table_is_external = is_external;
        self
    }
}

impl PlanResolver<'_> {
    /// Builds a write logical plan and any catalog preconditions needed before executing it.
    pub(super) async fn resolve_write_with_builder(
        &self,
        mut input: LogicalPlan,
        builder: WritePlanBuilder,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let WritePlanBuilder {
            mode,
            target,
            format,
            partition_by,
            insert_partition,
            bucket_by,
            sort_by,
            cluster_by,
            options,
            table_properties,
            table_comment,
            table_is_external,
            sql_insert,
            identity_columns_to_track,
        } = builder;

        let Some(mode) = mode else {
            return Err(PlanError::internal("mode is required for write builder"));
        };
        let Some(target) = target else {
            return Err(PlanError::internal("target is required for write builder"));
        };
        if !cluster_by.is_empty() {
            return Err(PlanError::todo("CLUSTER BY for write"));
        }
        let input_schema = input.schema().inner().clone();
        let use_session_overwrite_mode = self.config.dynamic_partition_overwrite
            && (matches!(mode, WriteMode::Truncate)
                || matches!(
                    (&target, &mode),
                    (WriteTarget::DataSource, WriteMode::Replace { .. })
                ));
        let mut write_format = format.unwrap_or_default();
        let mut sink_info = SinkInfo {
            input: input.clone(),
            identity_columns_to_track,
            sql_insert,
            // The mode and sort_order will be set later so these values are placeholders.
            mode: SinkMode::ErrorIfExists,
            partition_by: partition_by.clone(),
            sort_order: vec![],
            bucket_by: self.resolve_write_bucket_by(bucket_by.clone())?,
            options: options
                .into_iter()
                .map(|items| OptionLayer::OptionList { items })
                .collect(),
            lakehouse_table: None,
            snapshot_pins: None,
        };
        let mut preconditions = vec![];
        let mut skip_preconditions_on_empty_exec = false;
        let mut table_replacement = None;
        match target {
            WriteTarget::DataSource => {
                if !table_properties.is_empty() {
                    return Err(PlanError::invalid(
                        "table properties are not supported for writing to a data source",
                    ));
                }
                if write_format.is_empty() {
                    write_format = self.config.default_table_file_format.clone();
                }
                let should_rewrite_existing_delta_table_features =
                    !(matches!(&mode, WriteMode::ErrorIfExists | WriteMode::IgnoreIfExists)
                        || matches!(&mode, WriteMode::Replace { .. })
                            && Self::has_truthy_option(
                                &sink_info.options,
                                &["overwriteSchema", "overwrite_schema"],
                            ));
                if should_rewrite_existing_delta_table_features {
                    input = self
                        .rewrite_data_source_delta_table_features(
                            input,
                            &write_format,
                            &mut sink_info,
                            state,
                        )
                        .await?;
                }
                sink_info.sort_order =
                    self.resolve_write_sort_orders(&sort_by, input.schema().inner().as_ref())?;
                let schema_for_cond =
                    matches!(mode, WriteMode::TruncateIf { .. }).then_some(input_schema.as_ref());
                sink_info.mode = self
                    .resolve_write_mode(mode, schema_for_cond, state)
                    .await?;
            }
            WriteTarget::Table {
                table,
                mut column_match,
            } => {
                let mut partition_predicate = None;
                let allow_lake_relation = matches!(
                    mode,
                    WriteMode::Append { .. }
                        | WriteMode::Truncate
                        | WriteMode::TruncateIf { .. }
                        | WriteMode::TruncatePartitions
                );
                let info = self
                    .resolve_table_info_with_relation(&table, allow_lake_relation, state)
                    .await?;
                let mode = match mode {
                    WriteMode::SaveAsTableOverwrite { replace_where } => {
                        let conditional_delta = info.as_ref().is_some_and(|info| {
                            info.format.eq_ignore_ascii_case("delta")
                                && (write_format.is_empty()
                                    || write_format.eq_ignore_ascii_case(&info.format))
                        });
                        match replace_where.filter(|_| conditional_delta) {
                            Some(predicate) => WriteMode::truncate_where(predicate)?,
                            None => WriteMode::Replace {
                                error_if_absent: false,
                            },
                        }
                    }
                    mode => mode,
                };

                // Return early if the target exists and the mode says to skip
                if matches!(mode, WriteMode::IgnoreIfExists) && info.is_some() {
                    self.resolve_write_sort_orders(&sort_by, input.schema().inner().as_ref())?;
                    return Ok(LogicalPlanBuilder::empty(false).build()?);
                }

                // Error if the mode requires an existing target but it does not exist
                let requires_existing = matches!(
                    mode,
                    WriteMode::Append {
                        error_if_absent: true
                    } | WriteMode::Replace {
                        error_if_absent: true
                    } | WriteMode::Truncate
                        | WriteMode::TruncateIf { .. }
                        | WriteMode::TruncatePartitions
                );
                if requires_existing && info.is_none() {
                    return Err(PlanError::analysis(format!(
                        "[TABLE_OR_VIEW_NOT_FOUND] The table or view {} cannot be found",
                        table
                            .parts()
                            .iter()
                            .map(|part| format!("`{}`", part.as_ref().replace('`', "``")))
                            .collect::<Vec<_>>()
                            .join(".")
                    )));
                }

                // Compute the schema for conditional truncation before potentially consuming info
                let schema_for_cond = if matches!(mode, WriteMode::TruncateIf { .. }) {
                    info.as_ref().map(|i| i.schema())
                } else {
                    None
                };

                // Use the existing table metadata when the table exists and the mode is
                // "append or truncate" (as opposed to "replace or create").
                let use_existing = matches!(
                    mode,
                    WriteMode::Append { .. }
                        | WriteMode::Truncate
                        | WriteMode::TruncateIf { .. }
                        | WriteMode::TruncatePartitions
                );
                if !use_existing && info.as_ref().is_some_and(|i| !i.write_options.is_empty()) {
                    return Err(PlanError::invalid(
                        "Cannot create or replace a branch or table selector",
                    ));
                }
                if let Some(info) = info.as_ref().filter(|_| use_existing) {
                    let static_values = self
                        .resolve_insert_partition(insert_partition, info, state)
                        .await?;
                    if !static_values.is_empty() {
                        (input, column_match) = Self::add_static_partition_columns(
                            input,
                            column_match,
                            info,
                            &static_values,
                        )?;
                        if matches!(mode, WriteMode::Truncate) && !use_session_overwrite_mode {
                            partition_predicate = Self::static_partition_predicate(static_values);
                        }
                    }
                    if !table_properties.is_empty() {
                        return Err(PlanError::invalid(
                            "cannot specify table properties when writing to an existing table",
                        ));
                    }
                    let user_sort_order = self.resolve_existing_table_write_sort_orders(
                        &sort_by,
                        info,
                        input.schema().inner().as_ref(),
                    )?;
                    info.validate_write_info(
                        &write_format,
                        &sink_info,
                        &user_sort_order,
                        self.config.case_sensitive,
                    )?;
                    let lake_source_merge_schema = (info.format.eq_ignore_ascii_case("delta")
                        || info.format.eq_ignore_ascii_case("iceberg"))
                        && Self::has_truthy_option(
                            &sink_info.options,
                            &["mergeSchema", "merge_schema"],
                        );
                    let conditional_delta_by_name = info.format.eq_ignore_ascii_case("delta")
                        && matches!(&mode, WriteMode::TruncateIf { .. })
                        && matches!(&column_match, WriteColumnMatch::ByName);
                    if !lake_source_merge_schema {
                        sink_info
                            .identity_columns_to_track
                            .extend(Self::omitted_identity_columns(&input, &column_match, info)?);
                        if conditional_delta_by_name {
                            // Name alignment can fill omitted columns, but must not discard
                            // unknown columns before Delta validates a conditional overwrite.
                            for field in input.schema().fields() {
                                if !info
                                    .columns
                                    .iter()
                                    .any(|column| column.name.eq_ignore_ascii_case(field.name()))
                                {
                                    return Err(PlanError::invalid(format!(
                                        "column not found in target table: {}",
                                        field.name()
                                    )));
                                }
                            }
                        }
                        input = if conditional_delta_by_name
                            && input.schema().fields().len() < info.columns.len()
                        {
                            // Conditional Delta writes complete omitted columns by name even
                            // when the target has no column expressions or NOT NULL constraints.
                            self.rewrite_write_input_with_column_expressions(
                                input,
                                column_match,
                                info,
                                state,
                            )
                            .await?
                        } else {
                            self.rewrite_write_input(input, column_match, info, state)
                                .await?
                        };
                    } else if conditional_delta_by_name
                        && Self::can_rewrite_without_schema_changes(input.schema(), info)
                    {
                        // Normalize compatible inputs, including full-width generated values.
                        // Do not discard new fields or coerce supplied types before Delta
                        // validates schema evolution.
                        sink_info
                            .identity_columns_to_track
                            .extend(Self::omitted_identity_columns(&input, &column_match, info)?);
                        input = self
                            .rewrite_write_input_with_column_expressions(
                                input,
                                column_match,
                                info,
                                state,
                            )
                            .await?;
                    }
                    input = self
                        .apply_delta_table_constraints(input, info, state)
                        .await?;
                    if sink_info.partition_by.is_empty()
                        || !info.format.eq_ignore_ascii_case("iceberg")
                    {
                        sink_info.partition_by = info.partition_by.clone();
                    }
                    sink_info.sort_order = if info.format.eq_ignore_ascii_case("iceberg") {
                        vec![]
                    } else {
                        self.resolve_catalog_sort_orders(
                            &info.sort_by,
                            input.schema().inner().as_ref(),
                            lake_source_merge_schema,
                        )?
                    };
                    sink_info.bucket_by = info.bucket_by.clone().map(|x| x.into());
                    let location = info.location.clone().ok_or_else(|| {
                        PlanError::invalid(format!("table does not have a location: {table:?}"))
                    })?;
                    sink_info.options.push(OptionLayer::OptionList {
                        items: vec![("path".to_string(), location)],
                    });
                    if !info.write_options.is_empty() {
                        sink_info.options.push(OptionLayer::OptionList {
                            items: info.write_options.clone(),
                        });
                    }
                    write_format = info.format.clone();
                    sink_info.options.insert(
                        0,
                        OptionLayer::TablePropertyList {
                            items: info.properties.clone(),
                        },
                    );
                } else {
                    let write_options_had_location =
                        find_path_in_options(&sink_info.options).is_some();
                    sink_info.options.insert(
                        0,
                        OptionLayer::TablePropertyList {
                            items: table_properties,
                        },
                    );
                    // Create or replace the table
                    if write_format.is_empty() {
                        if let Some(format) = info.as_ref().map(|x| &x.format) {
                            write_format = format.clone();
                        } else {
                            write_format = self.config.default_table_file_format.clone();
                        }
                    }
                    let catalog_table = info
                        .as_ref()
                        .and_then(|info| info.catalog_table.clone())
                        .unwrap_or_else(|| {
                            table
                                .parts()
                                .iter()
                                .map(|part| part.as_ref().to_string())
                                .collect()
                        });
                    if let Some(location) = info.as_ref().and_then(|x| x.location.as_ref()) {
                        if write_format.eq_ignore_ascii_case("iceberg")
                            && matches!(mode, WriteMode::Replace { .. })
                            && let Some(requested) = find_path_in_options(&sink_info.options)
                            && requested != *location
                        {
                            let parse_location = |value: &str| {
                                parse_absolute_directory_url(value).ok_or_else(|| {
                                    PlanError::invalid(format!(
                                        "Iceberg table location must be an absolute path or URL: {value}"
                                    ))
                                })
                            };
                            if parse_location(&requested)? != parse_location(location)? {
                                return Err(PlanError::unsupported(
                                    "relocating an Iceberg table during replacement",
                                ));
                            }
                        }
                        sink_info.options.push(OptionLayer::OptionList {
                            items: vec![("path".to_string(), location.clone())],
                        });
                    } else {
                        let default_target = spec::ObjectName::from(catalog_table.clone());
                        let default_location =
                            self.resolve_default_table_location(&default_target).await?;
                        sink_info.options.insert(
                            0,
                            OptionLayer::OptionList {
                                items: vec![("path".to_string(), default_location)],
                            },
                        );
                    };
                    if sink_info
                        .partition_by
                        .iter()
                        .any(|field| field.transform.is_some())
                        && !write_format.eq_ignore_ascii_case("iceberg")
                    {
                        return Err(PlanError::unsupported(
                            "partition transforms are only supported for Iceberg tables",
                        ));
                    }
                    let table_location = find_path_in_options(&sink_info.options);
                    let create_mode = match &mode {
                        WriteMode::Append { .. } => CreateTableMode::CreateIfNotExists,
                        WriteMode::Replace {
                            error_if_absent: true,
                        } => CreateTableMode::Replace,
                        WriteMode::Replace {
                            error_if_absent: false,
                        } => CreateTableMode::CreateOrReplace,
                        // ErrorIfExists or IgnoreIfExists
                        _ => CreateTableMode::Create,
                    };
                    let is_iceberg = write_format.eq_ignore_ascii_case("iceberg");
                    let columns = input
                        .schema()
                        .inner()
                        .fields()
                        .iter()
                        .map(|f| {
                            if is_iceberg {
                                sail_common_datafusion::schema::nullable_query_field(f)
                            } else {
                                f.as_ref().clone()
                            }
                        })
                        .map(|f| CreateTableColumnOptions {
                            metadata: f
                                .metadata()
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect(),
                            name: f.name().clone(),
                            data_type: f.data_type().clone(),
                            nullable: f.is_nullable(),
                            comment: None,
                            default: None,
                            generated_always_as: None,
                            identity: None,
                        })
                        .collect();
                    // TODO: Revisit passing write options as table properties.
                    let properties: Vec<(String, String)> = sink_info
                        .options
                        .clone()
                        .into_iter()
                        .flat_map(|layer| match layer {
                            OptionLayer::OptionList { items } => items
                                .into_iter()
                                .filter_map(|(k, v)| {
                                    if !k.eq_ignore_ascii_case("path")
                                        && !k.eq_ignore_ascii_case("location")
                                        && !(is_iceberg
                                            && k.to_ascii_lowercase()
                                                .starts_with("snapshot-property."))
                                    {
                                        Some((format!("option.{k}"), v))
                                    } else {
                                        None
                                    }
                                })
                                .collect(),
                            OptionLayer::TablePropertyList { items } => items,
                            _ => vec![],
                        })
                        .collect();
                    sink_info.sort_order =
                        self.resolve_write_sort_orders(&sort_by, input.schema().inner().as_ref())?;
                    let sort_by =
                        Self::catalog_table_sorts_from_sort_orders(&sink_info.sort_order)?;
                    let bucket_by = self.resolve_catalog_table_bucket_by(bucket_by)?;
                    if let Some(comment) = &table_comment
                        && (is_iceberg || write_format.eq_ignore_ascii_case("delta"))
                    {
                        sink_info.options.push(OptionLayer::TablePropertyList {
                            items: vec![("comment".to_string(), comment.clone())],
                        });
                    }
                    let mut create_options = CreateTableOptions {
                        columns,
                        comment: table_comment,
                        constraints: vec![],
                        location: table_location,
                        format: write_format.clone(),
                        partition_by,
                        sort_by,
                        bucket_by,
                        mode: create_mode,
                        properties,
                        is_external: table_is_external || write_options_had_location,
                        is_write_precondition: true,
                    };
                    let create_plan = self
                        .ctx
                        .extension::<CatalogManager>()?
                        .plan_lakehouse_create(
                            &catalog_table,
                            LakehouseCreateRequest {
                                catalog_table: catalog_table.clone(),
                                options: create_options.clone(),
                            },
                        )
                        .await?;
                    if let Some(location) = create_plan.table.status.location.clone()
                        && create_options.location.as_deref() != Some(location.as_str())
                    {
                        create_options.location = Some(location.clone());
                        sink_info.options.push(OptionLayer::OptionList {
                            items: vec![("path".to_string(), location)],
                        });
                    }
                    sink_info.lakehouse_table = Some(
                        create_plan
                            .table
                            .execution
                            .for_operation(LakehouseOperation::Write),
                    );
                    if write_format.eq_ignore_ascii_case("iceberg")
                        && matches!(mode, WriteMode::Replace { .. })
                    {
                        if info.is_none() && !write_options_had_location
                            && sink_info.lakehouse_table.as_ref().is_some_and(|binding| matches!(binding.commit, sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit))
                        {
                            create_options.location = None;
                        }
                        let replacement = self
                            .ctx
                            .extension::<CatalogManager>()?
                            .stage_table_replacement(&catalog_table, create_options.clone())
                            .await?;
                        sink_info.options.push(OptionLayer::OptionList {
                            items: vec![("path".to_string(), replacement.location.clone())],
                        });
                        if let Some(execution) = replacement.authority.execution() {
                            sink_info.lakehouse_table = Some(execution.clone());
                        }
                        table_replacement = Some(replacement);
                    }
                    if table_replacement.is_none() {
                        // A retried Delta overwrite may be a no-op. In that case
                        // preserve the existing catalog entry as well as the data.
                        skip_preconditions_on_empty_exec = info.is_some()
                            && write_format.eq_ignore_ascii_case("delta")
                            && matches!(mode, WriteMode::Replace { .. });
                        let command = CatalogCommand::CreateTable {
                            table: catalog_table,
                            options: create_options,
                        };
                        preconditions.push(Arc::new(self.resolve_catalog_command(command)?));
                    }
                }

                if sink_info.lakehouse_table.is_none() {
                    sink_info.lakehouse_table = info
                        .as_ref()
                        .and_then(|info| info.lakehouse_table.as_ref())
                        .map(|context| context.for_operation(LakehouseOperation::Write));
                }

                sink_info.mode = if let Some(replacement) = table_replacement {
                    SinkMode::ReplaceTable(Box::new(replacement))
                } else if let Some(predicate) = partition_predicate {
                    SinkMode::OverwriteIf {
                        condition: Box::new(ExprWithSource::new(predicate, None)),
                    }
                } else {
                    self.resolve_write_mode(mode, schema_for_cond.as_ref(), state)
                        .await?
                };
            }
        };
        input = self
            .rewrite_delta_check_constraints_from_options(input, &write_format, &sink_info, state)
            .await?;
        if use_session_overwrite_mode && matches!(sink_info.mode, SinkMode::Overwrite) {
            let option = if write_format.eq_ignore_ascii_case("delta") {
                Some("partitionOverwriteMode")
            } else if write_format.eq_ignore_ascii_case("iceberg") {
                Some("overwrite-mode")
            } else {
                None
            };
            if let Some(option) = option {
                sink_info.options.insert(
                    0,
                    OptionLayer::OptionList {
                        items: vec![(option.into(), "dynamic".into())],
                    },
                );
            }
        }
        sink_info.input = input;
        sink_info.snapshot_pins = state.existing_lake_snapshot_pins();
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let plan = registry
            .get_data_source(&write_format)?
            .create_writer(&self.ctx.state(), sink_info)
            .await?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(
                BarrierNode::new(preconditions, Arc::new(plan))
                    .with_skip_preconditions_on_empty_exec(skip_preconditions_on_empty_exec),
            ),
        }))
    }

    pub(super) fn resolve_write_cluster_by_columns(
        &self,
        cluster_by: Vec<spec::Identifier>,
    ) -> PlanResult<Vec<spec::ObjectName>> {
        Ok(cluster_by.into_iter().map(spec::ObjectName::bare).collect())
    }

    pub(super) async fn resolve_write_input(
        &self,
        input: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let fields = Self::get_field_names(input.schema(), state)?;
        Ok(rename_logical_plan(input, &fields)?)
    }

    /// Resolves write `sortBy` column names directly against the external-named write `schema`.
    fn resolve_write_sort_orders(
        &self,
        sort_by: &[spec::SortOrder],
        schema: &Schema,
    ) -> PlanResult<Vec<Sort>> {
        if sort_by.is_empty() {
            return Ok(vec![]);
        }
        let mut seen_indices: HashSet<usize> = HashSet::with_capacity(sort_by.len());
        let mut out = Vec::with_capacity(sort_by.len());
        for sort in sort_by {
            let name = match sort.child.as_ref() {
                spec::Expr::UnresolvedAttribute {
                    name,
                    plan_id: None,
                    is_metadata_column: false,
                } => match name.parts() {
                    [part] => part.as_ref(),
                    parts => {
                        return Err(PlanError::analysis(format!(
                            "[UNRESOLVED_COLUMN] Cannot find column {}",
                            parts
                                .iter()
                                .map(AsRef::as_ref)
                                .collect::<Vec<_>>()
                                .join(".")
                        )));
                    }
                },
                _ => {
                    return Err(PlanError::unsupported(
                        "sort column must be a column reference in write sortBy",
                    ));
                }
            };
            let (field_idx, field) = find_unique_write_field(
                schema,
                name,
                self.config.case_sensitive,
            )?
            .ok_or_else(|| {
                PlanError::analysis(format!("[UNRESOLVED_COLUMN] Cannot find column {name}"))
            })?;
            let canonical = field.name().as_str();
            if !seen_indices.insert(field_idx) {
                return Err(PlanError::analysis(format!(
                    "[COLUMN_ALREADY_EXISTS] The column `{canonical}` already exists."
                )));
            }
            if !is_orderable_field(field) {
                let data_type = self
                    .ctx
                    .extension::<PlanService>()
                    .and_then(|service| service.plan_formatter().field_to_simple_string(field))
                    .unwrap_or_else(|_| field.data_type().to_string());
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] The `sortorder` does not support ordering on type \"{data_type}\"."
                )));
            }
            out.push(Self::sort_with_options(
                Expr::Column(Column::new_unqualified(canonical)),
                sort.direction.clone(),
                sort.null_ordering.clone(),
            ));
        }
        Ok(out)
    }

    fn catalog_table_sorts_from_sort_orders(sorts: &[Sort]) -> PlanResult<Vec<CatalogTableSort>> {
        sorts
            .iter()
            .map(|sort| match &sort.expr {
                Expr::Column(col) => {
                    if sort.nulls_first != sort.asc {
                        return Err(PlanError::unsupported(
                            "non-default sort column null ordering when creating a table",
                        ));
                    }
                    Ok(CatalogTableSort {
                        column: col.name.clone(),
                        ascending: sort.asc,
                    })
                }
                _ => Err(PlanError::internal(
                    "resolved write sort order must be a column reference",
                )),
            })
            .collect()
    }

    fn resolve_existing_table_write_sort_orders(
        &self,
        sort_by: &[spec::SortOrder],
        info: &TableInfo,
        input_schema: &Schema,
    ) -> PlanResult<Vec<Sort>> {
        if sort_by.is_empty() {
            return Ok(vec![]);
        }
        let table_schema = (!info.columns.is_empty()).then(|| info.schema());
        let sort_schema = table_schema.as_ref().unwrap_or(input_schema);
        self.resolve_write_sort_orders(sort_by, sort_schema)
    }

    fn resolve_catalog_sort_orders(
        &self,
        sort_by: &[CatalogTableSort],
        schema: &Schema,
        skip_missing: bool,
    ) -> PlanResult<Vec<Sort>> {
        let mut out = Vec::with_capacity(sort_by.len());
        for sort in sort_by {
            let mut exact = schema.fields().iter().filter(|f| f.name() == &sort.column);
            let field = match (exact.next(), exact.next()) {
                (Some(field), None) => field.as_ref(),
                (Some(_), Some(_)) => {
                    let count = 2 + exact.count();
                    return Err(PlanError::analysis(format!(
                        "[AMBIGUOUS_REFERENCE] Reference {} is ambiguous, found: {count} matches",
                        sort.column
                    )));
                }
                (None, _) => {
                    let Some((_, field)) =
                        find_unique_write_field(schema, &sort.column, self.config.case_sensitive)?
                    else {
                        if skip_missing {
                            continue;
                        }
                        return Err(PlanError::analysis(format!(
                            "[UNRESOLVED_COLUMN] Cannot find column {}",
                            sort.column
                        )));
                    };
                    field
                }
            };
            out.push(
                CatalogTableSort {
                    column: field.name().clone(),
                    ascending: sort.ascending,
                }
                .into(),
            );
        }
        Ok(out)
    }

    /// Resolves the write mode against an optional table schema.
    /// If the table schema is not specified, conditional overwrite is not allowed.
    async fn resolve_write_mode(
        &self,
        mode: WriteMode,
        schema: Option<&Schema>,
        state: &mut PlanResolverState,
    ) -> PlanResult<SinkMode> {
        match mode {
            WriteMode::ErrorIfExists => Ok(SinkMode::ErrorIfExists),
            WriteMode::IgnoreIfExists => Ok(SinkMode::IgnoreIfExists),
            WriteMode::Append { .. } => Ok(SinkMode::Append),
            WriteMode::Replace { .. } | WriteMode::Truncate => Ok(SinkMode::Overwrite),
            WriteMode::TruncateIf { condition } => {
                let Some(schema) = schema else {
                    return Err(PlanError::internal(
                        "conditional overwrite is not allowed without a table schema",
                    ));
                };
                let names = state.register_fields(schema.fields());
                let schema = rename_schema(schema, &names)?;
                let schema = Arc::new(DFSchema::try_from(schema)?);
                let expr = self
                    .resolve_expression(condition.expr, &schema, state)
                    .await?;
                let expr = self.rewrite_expression_for_external_schema(expr, state)?;
                Ok(SinkMode::OverwriteIf {
                    condition: Box::new(ExprWithSource::new(expr, condition.source)),
                })
            }
            WriteMode::TruncatePartitions => Ok(SinkMode::OverwritePartitions),
            WriteMode::SaveAsTableOverwrite { .. } => Err(PlanError::internal(
                "saveAsTable overwrite must be normalized against the target table",
            )),
        }
    }

    pub(super) async fn resolve_table_info(
        &self,
        table: &spec::ObjectName,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<TableInfo>> {
        self.resolve_table_info_with_relation(table, false, state)
            .await
    }

    async fn resolve_table_info_with_relation(
        &self,
        table: &spec::ObjectName,
        allow_lake_relation: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<TableInfo>> {
        let catalog_table: Vec<String> = table.clone().into();
        let manager = self.ctx.extension::<CatalogManager>()?;
        // The table shares the catalog lookup of the reads in the query, so that the query
        // writes to the table metadata that it reads.
        let lookup = Self::lookup_catalog_table(&manager, &catalog_table, state).await;
        let (lookup, write_options) = match lookup {
            Ok(x) => (x, Vec::new()),
            Err(CatalogError::NotFound(_, _) | CatalogError::NotSupported(_)) => {
                if !allow_lake_relation {
                    return Ok(None);
                }
                let Some((candidate_name, base_reference)) = catalog_table.split_last() else {
                    return Ok(None);
                };
                if base_reference.is_empty() {
                    return Ok(None);
                }
                let base_lookup =
                    match Self::lookup_catalog_table(&manager, base_reference, state).await {
                        Ok(lookup) => lookup,
                        Err(
                            CatalogError::NotFound(_, _)
                            | CatalogError::NotSupported(_)
                            | CatalogError::InvalidArgument(_),
                        ) => return Ok(None),
                        Err(e) => return Err(e.into()),
                    };
                let TableKind::Table { format, .. } = &base_lookup.0.kind else {
                    return Ok(None);
                };
                let registry = self.ctx.extension::<DataSourceRegistry>()?;
                let Some(lake_source) = registry.get_lake_source_if_supported(format)? else {
                    return Ok(None);
                };
                let Some(relation_provider) = lake_source.relation_provider() else {
                    return Ok(None);
                };
                match relation_provider.resolve_relation(candidate_name) {
                    sail_common_datafusion::lakerelation::LakeRelationResolution::Unrecognized => {
                        return Ok(None);
                    }
                    sail_common_datafusion::lakerelation::LakeRelationResolution::Unsupported {
                        reason,
                    } => {
                        return Err(PlanError::unsupported(reason));
                    }
                    sail_common_datafusion::lakerelation::LakeRelationResolution::Supported(
                        relation,
                    ) => match relation.write() {
                        sail_common_datafusion::lakerelation::LakeRelationWrite::Disallowed {
                            reason,
                        } => return Err(PlanError::invalid(reason.clone())),
                        sail_common_datafusion::lakerelation::LakeRelationWrite::Options(
                            options,
                        ) => (base_lookup, options.clone()),
                    },
                }
            }
            Err(e) => return Err(e.into()),
        };
        let (status, resolved) = lookup.as_ref();
        match &status.kind {
            TableKind::Table {
                columns,
                comment: _,
                constraints: _,
                location,
                format,
                partition_by,
                sort_by,
                bucket_by,
                properties,
                is_external: _,
            } => {
                let mut columns = columns.clone();
                let location = location.clone();
                let format = format.clone();
                let mut partition_by = partition_by.clone();
                let sort_by = sort_by.clone();
                let bucket_by = bucket_by.clone();
                let mut properties = properties.clone();
                let resolved = resolved.as_ref().ok_or_else(|| {
                    PlanError::internal("catalog table without lakehouse resolution")
                })?;
                let lakehouse_table = self
                    .begin_resolved_table_access(resolved, LakehouseOperation::Read)
                    .await?;
                let write_precondition_lakehouse_table =
                    Some(lakehouse_table.for_operation(LakehouseOperation::WritePrecondition));
                let mut default_values = HashMap::new();
                // When a table is created without column definitions
                // (e.g. `CREATE TABLE t USING fmt`), the catalog stores an empty column list.
                // Discover the schema from the data source so that write operations
                // (INSERT INTO) can validate the input schema correctly.
                if columns.is_empty() || format.eq_ignore_ascii_case("iceberg") {
                    let registry = self.ctx.extension::<DataSourceRegistry>().map_err(|e| {
                        PlanError::invalid(format!(
                            "failed to access source registry for table `{table:?}`: {e}",
                        ))
                    })?;
                    let data_source = registry.get_data_source(&format).map_err(|e| {
                        PlanError::invalid(format!(
                            "failed to resolve data source `{format}` for table `{table:?}`: {e}",
                        ))
                    })?;
                    let info = SourceInfo {
                        paths: location.iter().cloned().collect(),
                        lakehouse_table: write_precondition_lakehouse_table.clone(),
                        schema: None,
                        constraints: Default::default(),
                        partition_by: vec![],
                        bucket_by: None,
                        sort_order: vec![],
                        options: vec![OptionLayer::TablePropertyList {
                            items: properties.to_vec(),
                        }],
                        read_case_sensitive: self.config.case_sensitive,
                        snapshot_pins: state.existing_lake_snapshot_pins(),
                    };
                    if let Some(lake_source) = registry
                        .get_lake_source_if_supported(&format)
                        .map_err(PlanError::from)?
                    {
                        let metadata = lake_source
                            .infer_metadata(&self.ctx.state(), info)
                            .await
                            .map_err(|e| {
                                PlanError::invalid(format!(
                                    "failed to infer metadata for table `{table:?}` from format `{format}`: {e}",
                                ))
                            })?;
                        if columns.is_empty() {
                            columns =
                                Self::table_columns_from_format_schema(metadata.schema.as_ref());
                        } else {
                            columns.retain(|column| {
                                metadata.schema.field_with_name(&column.name).is_ok()
                            });
                            Self::merge_format_columns(&mut columns, metadata.schema.as_ref());
                        }
                        if format.eq_ignore_ascii_case("delta")
                            && let Some(fields) = metadata.partition_by
                        {
                            partition_by = fields;
                        }
                        for field in metadata.schema.fields() {
                            if let Some(value) =
                                ColumnFeatures::from_field(field).current_default_value()?
                            {
                                default_values.insert(field.name().clone(), value);
                            }
                        }
                        if !metadata.properties.is_empty() {
                            let mut merged_properties = metadata.properties;
                            merged_properties.extend(properties);
                            properties = merged_properties;
                        }
                    } else {
                        let schema = data_source
                            .infer_schema(&self.ctx.state(), info)
                            .await
                            .map_err(|e| {
                                PlanError::invalid(format!(
                                    "failed to infer schema for table `{table:?}` from data source `{format}`: {e}",
                                ))
                            })?;
                        columns = Self::table_columns_from_format_schema(schema.as_ref());
                    }
                } else if format.eq_ignore_ascii_case("delta") && location.is_some() {
                    let registry = self.ctx.extension::<DataSourceRegistry>().map_err(|e| {
                        PlanError::invalid(format!(
                            "failed to access lake source registry for table `{table:?}`: {e}",
                        ))
                    })?;
                    let lake_source = registry.get_lake_source(&format).map_err(|e| {
                        PlanError::invalid(format!(
                            "failed to resolve lake source `{format}` for table `{table:?}`: {e}",
                        ))
                    })?;
                    let info = SourceInfo {
                        paths: location.iter().cloned().collect(),
                        lakehouse_table: write_precondition_lakehouse_table,
                        schema: None,
                        constraints: Default::default(),
                        partition_by: vec![],
                        bucket_by: None,
                        sort_order: vec![],
                        options: vec![OptionLayer::TablePropertyList {
                            items: properties.to_vec(),
                        }],
                        read_case_sensitive: self.config.case_sensitive,
                        snapshot_pins: state.existing_lake_snapshot_pins(),
                    };
                    match lake_source.infer_metadata(&self.ctx.state(), info).await {
                        Ok(metadata) => {
                            Self::merge_format_columns(&mut columns, metadata.schema.as_ref());
                            if let Some(fields) = metadata.partition_by {
                                partition_by = fields;
                            }
                            if !metadata.properties.is_empty() {
                                let mut merged_properties = metadata.properties;
                                merged_properties.extend(properties);
                                properties = merged_properties;
                            }
                        }
                        Err(e) => {
                            log::debug!(
                                "using catalog metadata for Delta table `{table:?}` because the Delta log metadata could not be loaded yet: {e}"
                            );
                        }
                    }
                }
                Ok(Some(TableInfo {
                    catalog_table: Some(resolved.execution.catalog_table.clone()),
                    lakehouse_table: Some(lakehouse_table),
                    columns,
                    default_values,
                    location,
                    format,
                    partition_by,
                    sort_by,
                    bucket_by,
                    properties,
                    write_options,
                }))
            }
            _ => Ok(None),
        }
    }

    fn table_columns_from_format_schema(schema: &Schema) -> Vec<TableColumnStatus> {
        schema
            .fields()
            .iter()
            .map(|field| Self::table_column_from_format_field(field.as_ref()))
            .collect()
    }

    fn table_column_from_format_field(field: &Field) -> TableColumnStatus {
        // Read Delta column features from Arrow field metadata. `ColumnFeatures`
        // transparently JSON-unwraps generation expressions when external
        // writers store them as JSON-encoded strings.
        let features = ColumnFeatures::from_field(field);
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
            is_partition: false,
            is_bucket: false,
            is_cluster: false,
        }
    }

    fn merge_format_columns(columns: &mut Vec<TableColumnStatus>, schema: &Schema) {
        let fields_by_name = schema
            .fields()
            .iter()
            .map(|field| (field.name().to_lowercase(), field.as_ref()))
            .collect::<HashMap<_, _>>();
        let existing_names = columns
            .iter()
            .map(|column| column.name.to_lowercase())
            .collect::<HashSet<_>>();

        for column in columns.iter_mut() {
            let Some(field) = fields_by_name.get(&column.name.to_lowercase()) else {
                continue;
            };
            let features = ColumnFeatures::from_field(field);
            column.metadata = field
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            column.data_type = field.data_type().clone();
            column.nullable = field.is_nullable();
            column.default = features.current_default();
            column.generated_always_as = features.generation_expression();
            column.identity = features.identity();
        }

        columns.extend(
            schema
                .fields()
                .iter()
                .filter(|field| !existing_names.contains(&field.name().to_lowercase()))
                .map(|field| Self::table_column_from_format_field(field.as_ref())),
        );
    }

    pub(super) fn omitted_identity_columns(
        input: &LogicalPlan,
        column_match: &WriteColumnMatch,
        info: &TableInfo,
    ) -> PlanResult<Vec<String>> {
        if !info.columns.iter().any(|column| column.identity.is_some()) {
            return Ok(Vec::new());
        }
        let required_count = info
            .columns
            .iter()
            .filter(|column| !info.column_is_omittable(column, column_match))
            .count();
        let provided = Self::classify_input_to_table_columns(
            input,
            column_match,
            info,
            input.schema().fields().len(),
            info.columns.len(),
            required_count,
        )?;
        Ok(info
            .columns
            .iter()
            .zip(provided)
            .filter(|(column, value)| column.identity.is_some() && value.is_none())
            .map(|(column, _)| column.name.clone())
            .collect())
    }

    pub(super) async fn rewrite_write_input(
        &self,
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let has_column_expressions = info.columns.iter().any(|c| {
            c.generated_always_as.is_some() || info.has_column_default(c) || c.identity.is_some()
        });
        let has_default_values = Self::plan_has_default_column_value(&input)?;
        let requires_delta_not_null_metadata =
            info.format.eq_ignore_ascii_case("delta") && info.columns.iter().any(|c| !c.nullable);
        let missing_lakehouse_columns = input.schema().fields().len() < info.columns.len()
            && match &column_match {
                WriteColumnMatch::ByName => info.format.eq_ignore_ascii_case("iceberg"),
                WriteColumnMatch::ByColumns { .. } => {
                    info.format.eq_ignore_ascii_case("iceberg")
                        || info.format.eq_ignore_ascii_case("delta")
                }
                WriteColumnMatch::ByPosition => false,
            };
        if has_column_expressions
            || has_default_values
            || requires_delta_not_null_metadata
            || missing_lakehouse_columns
        {
            self.rewrite_write_input_with_column_expressions(input, column_match, info, state)
                .await
        } else {
            self.rewrite_standard_write_input(input, column_match, info)
        }
    }

    /// Casts a value to the type of its table column. Spark takes the wall-clock time of a
    /// TIMESTAMP value in the session time zone for a TIMESTAMP_NTZ column, and Arrow in UTC.
    // TODO: Spark does the same for nested TIMESTAMP_NTZ fields, which still take the UTC
    //  wall-clock time here.
    pub(super) fn cast_to_column(
        &self,
        expr: Expr,
        field: &datafusion::arrow::datatypes::Field,
        schema: &DFSchema,
    ) -> PlanResult<Expr> {
        let data_type = field.data_type();
        let expr = if sail_common_datafusion::uuid::contains_uuid(field) {
            datafusion_expr::ScalarUDF::from(sail_common_datafusion::uuid::UuidCast::new(
                Arc::new(field.clone()),
                false,
            ))
            .call(vec![expr])
        } else {
            expr
        };
        Ok(match (expr.get_type(schema)?, data_type) {
            (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
                session_wall_clock(expr, data_type, &self.config.session_timezone_label())
            }
            _ => expr.cast_to(data_type, schema)?,
        })
    }

    fn can_rewrite_without_schema_changes(schema: &DFSchema, info: &TableInfo) -> bool {
        let mut supplied = HashSet::new();
        for field in schema.fields() {
            let matches = info
                .columns
                .iter()
                .enumerate()
                .filter(|(_, column)| column.name.eq_ignore_ascii_case(field.name()))
                .collect::<Vec<_>>();
            let Ok((index, column)) = matches.one() else {
                return false;
            };
            if !supplied.insert(index) || field.data_type() != column.field().data_type() {
                return false;
            }
        }
        true
    }

    /// Fast path for tables without column-level expressions (no generated columns,
    /// no defaults, no identity). Pure schema coercion with alias/cast.
    fn rewrite_standard_write_input(
        &self,
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
    ) -> PlanResult<LogicalPlan> {
        let table_schema = Schema::new(info.columns.iter().map(|x| x.field()).collect::<Vec<_>>());
        if input.schema().fields().len() != table_schema.fields().len() {
            return Err(PlanError::invalid(format!(
                "input schema for INSERT has {} fields, but table schema has {} fields",
                input.schema().fields().len(),
                table_schema.fields().len()
            )));
        }
        match column_match {
            WriteColumnMatch::ByPosition => {
                let expr = input
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(table_schema.fields().iter())
                    .map(|(column, field)| {
                        let expr = self.cast_to_column(col(column), field, input.schema())?;
                        Ok(Self::make_nullable_if_needed(expr, field, input.schema())?
                            .alias(field.name()))
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(LogicalPlanBuilder::new(input).project(expr)?.build()?)
            }
            WriteColumnMatch::ByName => {
                let expr = table_schema
                    .fields()
                    .iter()
                    .map(|field| {
                        let name = field.name();
                        let matches = input
                            .schema()
                            .fields()
                            .iter()
                            .filter(|f| f.name().eq_ignore_ascii_case(name))
                            .map(|f| {
                                let expr = self.cast_to_column(
                                    col(Column::from_name(f.name())),
                                    field,
                                    input.schema(),
                                )?;
                                Self::make_nullable_if_needed(expr, field, input.schema())
                            })
                            .collect::<PlanResult<Vec<_>>>()?;
                        if matches.is_empty() {
                            Err(PlanError::invalid(format!(
                                "column not found for INSERT: {name}"
                            )))
                        } else {
                            matches
                                .one()
                                .map_err(|_| {
                                    PlanError::invalid(format!("ambiguous column: {name}"))
                                })
                                .map(|expr| expr.alias(name))
                        }
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(LogicalPlanBuilder::new(input).project(expr)?.build()?)
            }
            WriteColumnMatch::ByColumns { columns } => {
                if input.schema().fields().len() != columns.len() {
                    return Err(PlanError::invalid(format!(
                        "input schema for INSERT has {} fields, but {} columns are specified",
                        input.schema().fields().len(),
                        columns.len()
                    )));
                }
                let expr = input
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(columns)
                    .map(|(column, name)| col(column).alias(name))
                    .collect::<Vec<_>>();
                let plan = LogicalPlanBuilder::new(input).project(expr)?.build()?;
                self.rewrite_standard_write_input(plan, WriteColumnMatch::ByName, info)
            }
        }
    }

    /// Rewrite the write input when the target table has column-level expressions
    /// (currently: generated columns). This is the unified path that governs:
    ///
    /// - Column matching: `ByPosition` / `ByName` / `ByColumns` are all normalized
    ///   to a per-table-column provenance map of `input_provided | generated_only`.
    /// - Expression resolution: generation expressions are parsed, analyzed, and
    ///   resolved against an intermediate projection whose fields carry the
    ///   non-generated input values (keyed by registered field IDs).
    /// - Protocol enforcement: when the user explicitly provides a value for a
    ///   generated column, the Delta protocol requires
    ///   `(value <=> expr) IS TRUE`, including explicit NULLs. We enforce this with
    ///   `CASE WHEN cond THEN gen_expr ELSE raise_error(msg) END`, so mismatches
    ///   fail at runtime instead of being silently overwritten.
    /// - Metadata propagation: `delta.generationExpression` is attached via
    ///   `Alias::with_metadata` so the final arrow schema reaching the writer
    ///   carries it — this is the canonical carrier for column-level metadata.
    ///
    /// This helper is structured so that identity columns and default columns
    /// can be introduced here using the same column-expression plumbing.
    async fn rewrite_write_input_with_column_expressions(
        &self,
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let table_field_count = info.columns.len();
        let optional_count = info
            .columns
            .iter()
            .filter(|c| info.column_is_omittable(c, &column_match))
            .count();

        let required_count = table_field_count - optional_count;
        let input_field_count = input.schema().fields().len();

        // Determine, for each table column, whether the user provided a value (`Some(expr)`
        // where `expr` is taken from the input plan) or not (`None`, generated cols only).
        // This produces a deterministic mapping regardless of the column-match strategy.
        let provided_by_input = Self::classify_input_to_table_columns(
            &input,
            &column_match,
            info,
            input_field_count,
            table_field_count,
            required_count,
        )?;
        let default_input_exprs = self.resolve_default_input_expressions(info, state).await?;
        let input = self.rewrite_default_column_values_in_input(
            input,
            &provided_by_input,
            &default_input_exprs,
        )?;

        // Register field IDs for each table column. Non-generated cols get their input
        // aliased to this field ID in the intermediate plan; generated cols are computed
        // against the intermediate plan in the final projection.
        let field_ids: Vec<String> = info
            .columns
            .iter()
            .map(|c| state.register_field_name(c.name.clone()))
            .collect();

        // Field IDs for user-provided values of generated columns — only used when the
        // user explicitly supplied a value, so the final projection can reach the value
        // via the intermediate plan to enforce the CHECK.
        let mut gen_check_field_ids: Vec<Option<String>> = vec![None; table_field_count];

        // Build intermediate plan: one alias expression per non-generated/non-identity table column,
        // plus one extra alias per user-provided generated-column value.
        // Cast each expression to the target column type so that generation expressions
        // are resolved against correctly-typed values (e.g. INT -> BIGINT, string ->
        // timestamp) and the mismatch check compares type-compatible values.
        let mut intermediate_aliases: Vec<Expr> = Vec::new();
        for (idx, provided) in provided_by_input.iter().enumerate() {
            let col = &info.columns[idx];
            if col.generated_always_as.is_some() {
                if let Some(user_expr) = provided {
                    let check_id = state.register_hidden_field_name(format!("{}__user", col.name));
                    let cast_expr =
                        self.cast_to_column(user_expr.clone(), &col.field(), input.schema())?;
                    intermediate_aliases.push(cast_expr.alias(check_id.clone()));
                    gen_check_field_ids[idx] = Some(check_id);
                }
                continue;
            }
            if let Some(identity) = &col.identity {
                if let Some(user_expr) = provided {
                    if !identity.allow_explicit_insert {
                        return Err(PlanError::invalid(format!(
                            "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                            col.name
                        )));
                    }
                    let cast_expr =
                        self.cast_to_column(user_expr.clone(), &col.field(), input.schema())?;
                    intermediate_aliases.push(cast_expr.alias(field_ids[idx].clone()));
                }
                continue;
            }
            let input_expr = if let Some(input_expr) = provided {
                input_expr.clone()
            } else if info.column_is_omittable(col, &column_match) {
                default_input_exprs[idx].clone()
            } else {
                return Err(PlanError::invalid(format!(
                    "INSERT is missing value for non-generated column `{}`",
                    col.name
                )));
            };
            let cast_expr = self.cast_to_column(input_expr, &col.field(), input.schema())?;
            intermediate_aliases.push(cast_expr.alias(field_ids[idx].clone()));
        }
        let intermediate = LogicalPlanBuilder::new(input)
            .project(intermediate_aliases)?
            .build()?;
        let identities = info
            .columns
            .iter()
            .enumerate()
            .filter_map(|(index, column)| {
                column
                    .identity
                    .as_ref()
                    .filter(|_| provided_by_input[index].is_none())
                    .map(
                        |identity| sail_logical_plan::identity_generate::IdentityGenerateColumn {
                            output: field_ids[index].clone(),
                            column_name: column.name.clone(),
                            mask: None,
                            start: identity.start,
                            step: identity.step,
                            high_water_mark: identity.high_water_mark,
                        },
                    )
            })
            .collect::<Vec<_>>();
        let plan_for_final_projection = if identities.is_empty() {
            intermediate
        } else {
            LogicalPlan::Extension(datafusion_expr::logical_plan::Extension {
                node: Arc::new(
                    sail_logical_plan::identity_generate::IdentityGenerateNode::try_new(
                        Arc::new(intermediate),
                        identities,
                    )?,
                ),
            })
        };
        let intermediate_schema = plan_for_final_projection.schema().clone();

        // Resolve each generation expression against the intermediate schema.
        let mut gen_exprs: HashMap<String, Expr> = HashMap::new();
        for col in &info.columns {
            let Some(gen_expr_str) = col.generated_always_as.as_deref() else {
                continue;
            };
            let spec_expr = parse_delta_generation_expr(gen_expr_str)?;
            let resolved = self
                .resolve_expression(spec_expr, &intermediate_schema, state)
                .await?;
            gen_exprs.insert(col.name.clone(), resolved);
        }

        // Build the final projection (one expression per table column, in table order).
        // The output alias is the human-readable column name so the arrow schema reaching
        // the writer matches the catalog's table schema by name.
        let mut final_exprs: Vec<Expr> = Vec::with_capacity(info.columns.len());
        for (idx, table_col) in info.columns.iter().enumerate() {
            let out_name = table_col.name.clone();
            let field = table_col.field();
            let expr = if let Some(gen_expr_str) = table_col.generated_always_as.as_deref() {
                let gen_expr = gen_exprs.get(&table_col.name).cloned().ok_or_else(|| {
                    PlanError::internal(format!(
                        "expected resolved generation expression for `{}`",
                        table_col.name
                    ))
                })?;
                let final_expr = if let Some(check_id) = &gen_check_field_ids[idx] {
                    // Explicit NULL is a supplied value, not an omitted column.
                    // Delta requires null-safe equality with the generation expression.
                    // Cast both sides to the target column type so that type-compatible
                    // values (e.g. INT 2024 vs BIGINT 2024) are not treated as mismatches.
                    let user_value = col(Column::from_name(check_id));
                    let user_value_cast = user_value
                        .clone()
                        .cast_to(field.data_type(), &intermediate_schema)?;
                    let gen_expr_cast = gen_expr
                        .clone()
                        .cast_to(field.data_type(), &intermediate_schema)?;
                    let check = Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(user_value_cast),
                        Operator::IsNotDistinctFrom,
                        Box::new(gen_expr_cast),
                    ));
                    let err_msg = format!(
                        "[DELTA_GENERATED_COLUMNS_VALUE_MISMATCH] \
                         CHECK constraint for generated column `{}` \
                         (expression: {}) violated: user-provided value does not match.",
                        table_col.name, gen_expr_str
                    );
                    let raise = ScalarUDF::from(RaiseError::new()).call(vec![lit(err_msg)]);
                    when(check, gen_expr).otherwise(raise)?
                } else {
                    gen_expr
                };
                final_expr.cast_to(field.data_type(), &intermediate_schema)?
            } else if table_col.identity.is_some() {
                col(Column::from_name(&field_ids[idx]))
                    .cast_to(field.data_type(), &intermediate_schema)?
            } else {
                // Regular column: reference the aliased field in intermediate plan.
                col(Column::from_name(&field_ids[idx]))
                    .cast_to(field.data_type(), &intermediate_schema)?
            };
            let expr = Self::make_nullable_if_needed(expr, &field, &intermediate_schema)?;
            let field_meta = Self::make_column_field_metadata(
                table_col,
                info.format.eq_ignore_ascii_case("delta") && !table_col.nullable,
            );
            let alias = if let Some(meta) = field_meta {
                expr.alias_with_metadata(out_name, Some(meta))
            } else {
                expr.alias(out_name)
            };
            final_exprs.push(alias);
        }
        Ok(LogicalPlanBuilder::new(plan_for_final_projection)
            .project(final_exprs)?
            .build()?)
    }

    /// Build an `Expr` for each table column that references a user-provided input
    /// value (if any). `None` indicates the user did not supply a value for that
    /// table column (only valid for generated columns and identity columns).
    ///
    /// Rules per `column_match`:
    ///
    /// - `ByPosition`:
    ///   - If input has `table_field_count` fields: column `i` maps to input `i`.
    ///   - For non-Iceberg tables, if input has `required_count` fields: the input lines up
    ///     with required table columns; generated/default/identity columns get `None`.
    ///     Iceberg positional writes require the full table arity, even with defaults.
    ///   - Otherwise: error.
    /// - `ByName`: each table column looks up (case-insensitive) in the input schema.
    ///   Columns not found map to `None` (allowed only for generated/default/identity cols).
    /// - `ByColumns { columns }`: `columns` enumerates the table columns being
    ///   provided. Input field `i` binds to the table column whose name matches
    ///   `columns[i]` (case-insensitive). Anything not listed maps to `None`.
    fn classify_input_to_table_columns(
        input: &LogicalPlan,
        column_match: &WriteColumnMatch,
        info: &TableInfo,
        input_field_count: usize,
        table_field_count: usize,
        required_count: usize,
    ) -> PlanResult<Vec<Option<Expr>>> {
        let input_cols = input.schema().columns();
        let mut out: Vec<Option<Expr>> = vec![None; table_field_count];
        match column_match {
            WriteColumnMatch::ByPosition => {
                if input_field_count == table_field_count {
                    if let Some(column) = info.columns.iter().find(|c| {
                        c.identity
                            .as_ref()
                            .is_some_and(|i| !i.allow_explicit_insert)
                    }) {
                        return Err(PlanError::invalid(format!(
                            "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                            column.name
                        )));
                    }
                    for (i, input_col) in input_cols.iter().enumerate() {
                        out[i] = Some(col(input_col.clone()));
                    }
                } else if input_field_count == required_count
                    && !info.format.eq_ignore_ascii_case("iceberg")
                {
                    let mut required_idx = 0usize;
                    for (i, table_col) in info.columns.iter().enumerate() {
                        if info.column_is_omittable(table_col, column_match) {
                            continue;
                        }
                        out[i] = Some(col(input_cols[required_idx].clone()));
                        required_idx += 1;
                    }
                } else {
                    return Err(PlanError::invalid(format!(
                        "input schema for INSERT has {input_field_count} fields, but table schema has {table_field_count} fields (with {} generated/default/identity)",
                        table_field_count - required_count
                    )));
                }
            }
            WriteColumnMatch::ByName => {
                for field in input.schema().fields() {
                    if !info
                        .columns
                        .iter()
                        .any(|column| column.name.eq_ignore_ascii_case(field.name()))
                    {
                        return Err(PlanError::invalid(format!(
                            "column not found in target table: {}",
                            field.name()
                        )));
                    }
                }
                for (i, table_col) in info.columns.iter().enumerate() {
                    let mut matches = input
                        .schema()
                        .fields()
                        .iter()
                        .filter(|f| f.name().eq_ignore_ascii_case(&table_col.name));
                    let first = matches.next();
                    if matches.next().is_some() {
                        return Err(PlanError::invalid(format!(
                            "ambiguous column for INSERT by name: {}",
                            table_col.name
                        )));
                    }
                    if let Some(f) = first {
                        out[i] = Some(col(Column::from_name(f.name())));
                        if table_col
                            .identity
                            .as_ref()
                            .is_some_and(|identity| !identity.allow_explicit_insert)
                        {
                            return Err(PlanError::invalid(format!(
                                "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                                table_col.name
                            )));
                        }
                    } else if !info.column_is_omittable(table_col, column_match) {
                        return Err(PlanError::invalid(format!(
                            "column not found for INSERT by name: {}",
                            table_col.name
                        )));
                    }
                }
            }
            WriteColumnMatch::ByColumns { columns } => {
                if columns.len() != input_field_count {
                    return Err(PlanError::invalid(format!(
                        "input schema for INSERT has {input_field_count} fields, but {} columns are specified",
                        columns.len()
                    )));
                }
                let name_to_pos: HashMap<String, usize> = info
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| (c.name.to_lowercase(), i))
                    .collect();
                for (input_col, user_col) in input_cols.iter().zip(columns.iter()) {
                    let key = user_col.as_ref().to_lowercase();
                    let Some(&pos) = name_to_pos.get(&key) else {
                        return Err(PlanError::invalid(format!(
                            "column not found in target table: {}",
                            user_col.as_ref()
                        )));
                    };
                    if out[pos].is_some() {
                        return Err(PlanError::invalid(format!(
                            "column `{}` specified more than once in INSERT column list",
                            user_col.as_ref()
                        )));
                    }
                    if info.columns[pos]
                        .identity
                        .as_ref()
                        .is_some_and(|identity| !identity.allow_explicit_insert)
                    {
                        return Err(PlanError::invalid(format!(
                            "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                            info.columns[pos].name
                        )));
                    }
                    out[pos] = Some(col(input_col.clone()));
                }
                for table_col in &info.columns {
                    if !info.column_is_omittable(table_col, column_match)
                        && !columns
                            .iter()
                            .any(|name| name.as_ref().eq_ignore_ascii_case(&table_col.name))
                    {
                        return Err(PlanError::invalid(format!(
                            "INSERT is missing value for non-generated column `{}`",
                            table_col.name
                        )));
                    }
                }
            }
        }
        Ok(out)
    }

    async fn resolve_default_input_expressions(
        &self,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Expr>> {
        let empty_schema = Arc::new(DFSchema::empty());
        let mut out = Vec::with_capacity(info.columns.len());
        for column in &info.columns {
            let expr = if let Some(value) = info.default_values.get(&column.name) {
                lit(value.clone())
            } else if let Some(default) = column.default.as_deref() {
                self.resolve_column_default_expression(default, &empty_schema, state)
                    .await?
            } else {
                lit(ScalarValue::try_from(column.field().data_type())?)
            };
            out.push(expr);
        }
        Ok(out)
    }

    pub(super) async fn resolve_column_default_expression(
        &self,
        default: &str,
        empty_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        let ast_expr = sail_sql_analyzer::parser::parse_expression(default).map_err(|error| {
            PlanError::invalid(format!(
                "failed to parse default expression `{default}`: {error}"
            ))
        })?;
        let spec_expr =
            sail_sql_analyzer::expression::from_ast_expression(ast_expr).map_err(|error| {
                PlanError::invalid(format!(
                    "failed to analyze default expression `{default}`: {error}"
                ))
            })?;
        // A column reference cannot be a default value. Raw string defaults in
        // format metadata parse as unresolved attributes, so treat them as literals.
        let spec_expr = if matches!(spec_expr, spec::Expr::UnresolvedAttribute { .. }) {
            spec::Expr::Literal(spec::Literal::Utf8 {
                value: Some(default.to_string()),
            })
        } else {
            spec_expr
        };
        self.resolve_expression(spec_expr, empty_schema, state)
            .await
    }

    fn rewrite_default_column_values_in_input(
        &self,
        input: LogicalPlan,
        provided_by_input: &[Option<Expr>],
        default_input_exprs: &[Expr],
    ) -> PlanResult<LogicalPlan> {
        if !Self::plan_has_default_column_value(&input)? {
            return Ok(input);
        }

        let input_cols = input.schema().columns();
        let mut target_by_input = vec![None; input_cols.len()];
        for (target_idx, provided) in provided_by_input.iter().enumerate() {
            let Some(Expr::Column(column)) = provided else {
                continue;
            };
            let Some(input_idx) = input_cols.iter().position(|input_col| input_col == column)
            else {
                continue;
            };
            target_by_input[input_idx] = Some(target_idx);
        }

        let input = Self::rewrite_values_default_column_values(
            input,
            &target_by_input,
            default_input_exprs,
        )?;
        if Self::plan_has_default_column_value(&input)? {
            return Err(PlanError::invalid(
                "DEFAULT is only supported as a standalone VALUES item in INSERT",
            ));
        }
        Ok(input)
    }

    fn rewrite_values_default_column_values(
        input: LogicalPlan,
        target_by_input: &[Option<usize>],
        default_input_exprs: &[Expr],
    ) -> PlanResult<LogicalPlan> {
        match input {
            LogicalPlan::Values(values) => {
                let rows = values
                    .values
                    .into_iter()
                    .map(|row| {
                        row.into_iter()
                            .enumerate()
                            .map(|(idx, expr)| {
                                if Self::is_standalone_default_column_value_expr(&expr) {
                                    let Some(target_idx) =
                                        target_by_input.get(idx).and_then(|x| *x)
                                    else {
                                        return Err(PlanError::invalid(
                                            "DEFAULT could not be matched to a target column",
                                        ));
                                    };
                                    Ok(default_input_exprs[target_idx].clone())
                                } else if Self::expr_contains_default_column_value(&expr)? {
                                    Err(PlanError::invalid(
                                        "DEFAULT must be a standalone INSERT value",
                                    ))
                                } else {
                                    Ok(expr)
                                }
                            })
                            .collect::<PlanResult<Vec<_>>>()
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(LogicalPlanBuilder::values(rows)?.build()?)
            }
            LogicalPlan::Projection(projection) => {
                let mut child_targets = vec![None; projection.input.schema().fields().len()];
                let child_cols = projection.input.schema().columns();
                for (output_idx, target_idx) in target_by_input.iter().enumerate() {
                    let Some(target_idx) = target_idx else {
                        continue;
                    };
                    let Some(expr) = projection.expr.get(output_idx) else {
                        continue;
                    };
                    let child_column = match expr {
                        Expr::Column(column) => Some(column),
                        Expr::Alias(alias) => match alias.expr.as_ref() {
                            Expr::Column(column) => Some(column),
                            _ => None,
                        },
                        _ => None,
                    };
                    let Some(child_column) = child_column else {
                        continue;
                    };
                    let Some(child_idx) =
                        child_cols.iter().position(|column| column == child_column)
                    else {
                        continue;
                    };
                    child_targets[child_idx] = Some(*target_idx);
                }
                let input = Self::rewrite_values_default_column_values(
                    projection.input.as_ref().clone(),
                    &child_targets,
                    default_input_exprs,
                )?;
                Ok(LogicalPlan::Projection(Projection::try_new(
                    projection.expr,
                    Arc::new(input),
                )?))
            }
            other => Ok(other),
        }
    }

    pub(super) fn plan_has_default_column_value(plan: &LogicalPlan) -> PlanResult<bool> {
        Ok(exists_in_plan_or_cte_definitions(plan, &mut |node| {
            let mut found = false;
            node.apply_expressions(|expr| {
                if Self::expr_contains_default_column_value(expr)? {
                    found = true;
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            })?;
            Ok(found)
        })?)
    }

    fn make_nullable_if_needed(expr: Expr, field: &Field, schema: &DFSchema) -> PlanResult<Expr> {
        if field.is_nullable() && !expr.nullable(schema)? {
            let null = lit(ScalarValue::try_from(field.data_type())?);
            Ok(when(lit(true), expr).otherwise(null)?)
        } else {
            Ok(expr)
        }
    }

    pub(super) fn expr_contains_default_column_value(
        expr: &Expr,
    ) -> datafusion_common::Result<bool> {
        let mut found = false;
        expr.apply(|expr| {
            if Self::is_default_column_value_expr(expr) {
                found = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        Ok(found)
    }

    pub(super) fn is_standalone_default_column_value_expr(expr: &Expr) -> bool {
        if Self::is_default_column_value_expr(expr) {
            return true;
        }
        match expr {
            Expr::Cast(cast) => Self::is_default_column_value_expr(cast.expr.as_ref()),
            Expr::TryCast(cast) => Self::is_default_column_value_expr(cast.expr.as_ref()),
            _ => false,
        }
    }

    pub(super) fn is_default_column_value_expr(expr: &Expr) -> bool {
        matches!(
            expr,
            Expr::Placeholder(placeholder)
                if placeholder.id == DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID
        )
    }

    fn make_column_field_metadata(
        column: &TableColumnStatus,
        preserve_delta_not_null: bool,
    ) -> Option<FieldMetadata> {
        let mut builder = ColumnFeaturesBuilder::new();
        if let Some(gen_expr) = column.generated_always_as.as_deref() {
            builder = builder.with_generation_expression(gen_expr);
        }
        if let Some(default) = column.default.as_deref() {
            builder = builder.with_current_default(default);
        }
        if let Some(identity) = column.identity.as_ref() {
            builder = builder.with_identity(identity);
        }
        if preserve_delta_not_null {
            builder = builder.with_not_null_constraint();
        }
        let mut metadata = builder.build();
        metadata.insert(
            SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY.to_string(),
            column.nullable.to_string(),
        );
        Some(FieldMetadata::from(metadata))
    }

    pub(super) fn resolve_partition_by_expression(
        &self,
        expr: spec::Expr,
    ) -> PlanResult<CatalogPartitionField> {
        match expr {
            spec::Expr::UnresolvedAttribute {
                name,
                plan_id: None,
                is_metadata_column: false,
            } => {
                let name: Vec<String> = name.into();
                Ok(CatalogPartitionField {
                    column: name.join("."),
                    transform: None,
                })
            }
            spec::Expr::UnresolvedFunction(f) => resolve_partition_transform_function(f),
            _ => Err(PlanError::invalid(
                "partitioning column must be a column reference or transform function",
            )),
        }
    }

    /// Resolves partition expressions into catalog partition fields for a write.
    pub(super) fn resolve_write_partition_by_expressions(
        &self,
        partition_by: Vec<spec::Expr>,
    ) -> PlanResult<Vec<CatalogPartitionField>> {
        partition_by
            .into_iter()
            .map(|x| self.resolve_partition_by_expression(x))
            .collect()
    }

    fn resolve_write_bucket_by(
        &self,
        bucket_by: Option<spec::SaveBucketBy>,
    ) -> PlanResult<Option<BucketBy>> {
        Ok(bucket_by.map(|x| {
            let spec::SaveBucketBy {
                bucket_column_names,
                num_buckets,
            } = x;
            BucketBy {
                columns: bucket_column_names.into_iter().map(|x| x.into()).collect(),
                num_buckets,
            }
        }))
    }

    fn has_truthy_option(options: &[OptionLayer], keys: &[&str]) -> bool {
        options.iter().rev().any(|layer| match layer {
            OptionLayer::OptionList { items } | OptionLayer::TablePropertyList { items } => {
                items.iter().any(|(key, value)| {
                    keys.iter().any(|k| key.eq_ignore_ascii_case(k))
                        && value.eq_ignore_ascii_case("true")
                })
            }
            _ => false,
        })
    }
}

fn resolve_partition_transform_function(
    func: spec::UnresolvedFunction,
) -> PlanResult<CatalogPartitionField> {
    let function_name: Vec<String> = func.function_name.into();
    let function_name = function_name.one()?;
    let function_name_lower = function_name.to_lowercase();

    match function_name_lower.as_str() {
        "years" | "months" | "days" | "hours" => {
            let transform = match function_name_lower.as_str() {
                "years" => PartitionTransform::Year,
                "months" => PartitionTransform::Month,
                "days" => PartitionTransform::Day,
                "hours" => PartitionTransform::Hour,
                _ => unreachable!(),
            };
            let column = extract_partition_column_from_args(&func.arguments, 0)?;
            Ok(CatalogPartitionField {
                column,
                transform: Some(transform),
            })
        }
        "bucket" => {
            let num_buckets = extract_partition_int_arg(&func.arguments, 0, "bucket count")?;
            let column = extract_partition_column_from_args(&func.arguments, 1)?;
            Ok(CatalogPartitionField {
                column,
                transform: Some(PartitionTransform::Bucket(num_buckets)),
            })
        }
        "truncate" => {
            let (column, width) = extract_partition_truncate_args(&func.arguments)?;
            Ok(CatalogPartitionField {
                column,
                transform: Some(PartitionTransform::Truncate(width)),
            })
        }
        _ => Err(PlanError::invalid(format!(
            "unsupported partition transform function: {function_name}"
        ))),
    }
}

fn extract_partition_truncate_args(args: &[spec::Expr]) -> PlanResult<(String, u32)> {
    if let (Ok(column), Ok(width)) = (
        extract_partition_column_from_args(args, 0),
        extract_partition_int_arg(args, 1, "truncate width"),
    ) {
        return Ok((column, width));
    }
    if let (Ok(width), Ok(column)) = (
        extract_partition_int_arg(args, 0, "truncate width"),
        extract_partition_column_from_args(args, 1),
    ) {
        return Ok((column, width));
    }
    Err(PlanError::invalid(
        "truncate() expects a column reference and an integer literal width",
    ))
}

fn extract_partition_column_from_args(args: &[spec::Expr], index: usize) -> PlanResult<String> {
    let arg = args.get(index).ok_or_else(|| {
        PlanError::invalid(format!(
            "partition transform function requires argument at index {index}"
        ))
    })?;
    match arg {
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column: false,
        } => {
            let name: Vec<String> = name.clone().into();
            Ok(name.join("."))
        }
        _ => Err(PlanError::invalid(
            "partition transform function argument must be a column reference",
        )),
    }
}

fn extract_partition_int_arg(
    args: &[spec::Expr],
    index: usize,
    description: &str,
) -> PlanResult<u32> {
    let arg = args.get(index).ok_or_else(|| {
        PlanError::invalid(format!(
            "partition transform function requires {description} at index {index}"
        ))
    })?;
    match arg {
        spec::Expr::Literal(lit) => match lit {
            spec::Literal::Int8 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int16 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int32 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int64 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::UInt8 { value: Some(v) } => Ok(u32::from(*v)),
            spec::Literal::UInt16 { value: Some(v) } => Ok(u32::from(*v)),
            spec::Literal::UInt32 { value: Some(v) } => Ok(*v),
            spec::Literal::UInt64 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must fit in a 32-bit integer"))
            }),
            _ => Err(PlanError::invalid(format!(
                "{description} must be an integer literal"
            ))),
        },
        _ => Err(PlanError::invalid(format!(
            "{description} must be an integer literal"
        ))),
    }
}

fn write_column_names_match(left: &str, right: &str, case_sensitive: bool) -> bool {
    left == right || (!case_sensitive && spark_case_insensitive_name_eq(left, right))
}

fn find_unique_write_field<'a>(
    schema: &'a Schema,
    name: &str,
    case_sensitive: bool,
) -> PlanResult<Option<(usize, &'a Field)>> {
    let mut matched: Option<(usize, &'a Field)> = None;
    let mut match_count = 0usize;
    for (idx, field) in schema.fields().iter().enumerate() {
        if write_column_names_match(field.name(), name, case_sensitive) {
            match_count += 1;
            if matched.is_none() {
                matched = Some((idx, field.as_ref()));
            }
        }
    }
    match (match_count, matched) {
        (0, _) => Ok(None),
        (1, Some(found)) => Ok(Some(found)),
        _ => Err(PlanError::analysis(format!(
            "[AMBIGUOUS_REFERENCE] Reference {name} is ambiguous, found: {match_count} matches"
        ))),
    }
}

pub(super) struct TableInfo {
    pub(super) catalog_table: Option<Vec<String>>,
    pub(super) lakehouse_table: Option<LakehouseExecutionContext>,
    pub(super) columns: Vec<TableColumnStatus>,
    pub(super) default_values: HashMap<String, ScalarValue>,
    pub(super) location: Option<String>,
    pub(super) format: String,
    pub(super) partition_by: Vec<CatalogPartitionField>,
    pub(super) sort_by: Vec<CatalogTableSort>,
    pub(super) bucket_by: Option<CatalogTableBucketBy>,
    pub(super) properties: Vec<(String, String)>,
    pub(super) write_options: Vec<(String, String)>,
}

impl TableInfo {
    fn has_column_default(&self, column: &TableColumnStatus) -> bool {
        column.default.is_some() || self.default_values.contains_key(&column.name)
    }

    pub(super) fn column_is_omittable(
        &self,
        column: &TableColumnStatus,
        column_match: &WriteColumnMatch,
    ) -> bool {
        column.generated_always_as.is_some()
            || self.has_column_default(column)
            || column.identity.is_some()
            || ((self.format.eq_ignore_ascii_case("iceberg")
                || self.format.eq_ignore_ascii_case("delta"))
                && column.nullable
                && !matches!(column_match, WriteColumnMatch::ByPosition))
    }

    fn schema(&self) -> Schema {
        let fields = self
            .columns
            .iter()
            .map(|col| col.field())
            .collect::<Vec<_>>();
        Schema::new(fields)
    }

    fn validate_write_info(
        &self,
        format: &str,
        info: &SinkInfo,
        sort_order: &[Sort],
        case_sensitive: bool,
    ) -> PlanResult<()> {
        if !self.format.eq_ignore_ascii_case("iceberg")
            && !self.is_empty_or_equivalent_partitioning(&info.partition_by)
        {
            return Err(PlanError::invalid(
                "cannot specify a different partitioning when writing to an existing table",
            ));
        }
        if !self.is_empty_or_equivalent_bucketing(&info.bucket_by, sort_order, case_sensitive) {
            return Err(PlanError::invalid(
                "cannot specify a different bucketing when writing to an existing table",
            ));
        }
        if !format.is_empty() && !format.eq_ignore_ascii_case(&self.format) {
            return Err(PlanError::invalid(format!(
                "the format '{}' does not match the table data source format '{}'",
                format, self.format
            )));
        }
        Ok(())
    }

    fn is_empty_or_equivalent_partitioning(&self, partition_by: &[CatalogPartitionField]) -> bool {
        partition_by.is_empty()
            || (partition_by.len() == self.partition_by.len()
                && partition_by
                    .iter()
                    .zip(self.partition_by.iter())
                    .all(|(a, b)| Self::partition_fields_match(a, b)))
    }

    fn partition_fields_match(a: &CatalogPartitionField, b: &CatalogPartitionField) -> bool {
        fn normalize_transform(
            transform: Option<PartitionTransform>,
        ) -> Option<PartitionTransform> {
            match transform {
                None | Some(PartitionTransform::Identity) => None,
                Some(transform) => Some(transform),
            }
        }

        a.column.eq_ignore_ascii_case(&b.column)
            && normalize_transform(a.transform) == normalize_transform(b.transform)
    }

    fn is_empty_or_equivalent_bucketing(
        &self,
        bucket_by: &Option<BucketBy>,
        sort_by: &[Sort],
        case_sensitive: bool,
    ) -> bool {
        let bucket_by_match = match (bucket_by, &self.bucket_by) {
            (None, _) => true,
            (Some(b1), Some(b2)) => {
                b1.num_buckets == b2.num_buckets
                    && b1.columns.len() == b2.columns.len()
                    && b1
                        .columns
                        .iter()
                        .zip(&b2.columns)
                        .all(|(a, b)| write_column_names_match(a, b, case_sensitive))
            }
            (Some(_), None) => false,
        };
        let sort_by_match = match (sort_by, self.sort_by.as_slice()) {
            ([], _) => true,
            (_, []) => false,
            (s1, s2) => {
                s1.len() == s2.len()
                    && s1.iter().zip(s2.iter()).all(|(a, b)| {
                        let Sort {
                            expr:
                                Expr::Column(Column {
                                    relation: _,
                                    name,
                                    spans: _,
                                }),
                            asc,
                            nulls_first,
                        } = a
                        else {
                            return false;
                        };
                        write_column_names_match(name, &b.column, case_sensitive)
                            && *asc == b.ascending
                            && *nulls_first == b.ascending
                    })
            }
        };
        bucket_by_match && sort_by_match
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{Fields, IntervalUnit};
    use datafusion::prelude::SessionContext;
    use sail_common_datafusion::variant::variant_metadata_field;

    use super::*;
    use crate::config::PlanConfig;

    fn sort_col(name: &str) -> spec::SortOrder {
        spec::SortOrder {
            child: Box::new(spec::Expr::UnresolvedAttribute {
                name: spec::ObjectName::bare(name),
                plan_id: None,
                is_metadata_column: false,
            }),
            direction: spec::SortDirection::Ascending,
            null_ordering: spec::NullOrdering::Unspecified,
        }
    }

    fn resolver_with_case_sensitivity(
        ctx: &SessionContext,
        case_sensitive: bool,
    ) -> PlanResolver<'_> {
        let config = PlanConfig {
            case_sensitive,
            ..Default::default()
        };
        PlanResolver::new(ctx, Arc::new(config))
    }

    fn expected_sort(name: &str, asc: bool, nulls_first: bool) -> Sort {
        Sort::new(
            Expr::Column(Column::new_unqualified(name)),
            asc,
            nulls_first,
        )
    }

    fn expect_err<T>(result: PlanResult<T>, context: &str) -> PlanResult<PlanError> {
        result
            .err()
            .ok_or_else(|| PlanError::internal(format!("expected {context}")))
    }

    fn test_column(name: &str, data_type: DataType, nullable: bool) -> TableColumnStatus {
        TableColumnStatus {
            name: name.to_string(),
            data_type,
            nullable,
            comment: None,
            default: None,
            generated_always_as: None,
            is_partition: false,
            is_bucket: false,
            is_cluster: false,
            identity: None,
            metadata: Default::default(),
        }
    }

    fn table_info_with_sort(
        bucket_by: Option<CatalogTableBucketBy>,
        sort_by: Vec<CatalogTableSort>,
    ) -> TableInfo {
        TableInfo {
            catalog_table: None,
            lakehouse_table: None,
            columns: vec![],
            default_values: HashMap::new(),
            location: None,
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by,
            bucket_by,
            properties: vec![],
            write_options: vec![],
        }
    }

    #[test]
    fn resolve_write_sort_orders_case_insensitive_and_sensitive() -> PlanResult<()> {
        let ctx = SessionContext::new();
        let schema = Schema::new(vec![
            Field::new("Id", DataType::Int32, false),
            Field::new("Val", DataType::Utf8, true),
        ]);

        // Case-insensitive matches and canonicalizes to schema field casing.
        let ci = resolver_with_case_sensitivity(&ctx, false);
        let sorts = ci.resolve_write_sort_orders(&[sort_col("id"), sort_col("VAL")], &schema)?;
        assert_eq!(
            sorts,
            vec![
                expected_sort("Id", true, true),
                expected_sort("Val", true, true),
            ]
        );

        // Case-sensitive exact match succeeds; case mismatch fails.
        let cs = resolver_with_case_sensitivity(&ctx, true);
        let sorts = cs.resolve_write_sort_orders(&[sort_col("Id")], &schema)?;
        assert_eq!(sorts, vec![expected_sort("Id", true, true)]);
        let err = expect_err(
            cs.resolve_write_sort_orders(&[sort_col("id")], &schema),
            "error",
        )?;
        assert!(err.to_string().contains("[UNRESOLVED_COLUMN]"), "{err}");

        // Distinct cased columns `(x, X)` are non-duplicate under caseSensitive=true
        // and ambiguous under caseSensitive=false.
        let dual_schema = Schema::new(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("X", DataType::Int32, false),
        ]);
        let sorts = cs.resolve_write_sort_orders(&[sort_col("x"), sort_col("X")], &dual_schema)?;
        assert_eq!(
            sorts,
            vec![
                expected_sort("x", true, true),
                expected_sort("X", true, true),
            ]
        );
        let err = expect_err(
            ci.resolve_write_sort_orders(&[sort_col("x")], &dual_schema),
            "ambiguity error",
        )?;
        assert!(err.to_string().contains("[AMBIGUOUS_REFERENCE]"), "{err}");
        Ok(())
    }

    #[test]
    fn resolve_write_sort_orders_errors_and_literal_hash_column() -> PlanResult<()> {
        let ctx = SessionContext::new();
        let ci = resolver_with_case_sensitivity(&ctx, false);
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("#0", DataType::Int32, false),
        ]);

        // Literal `#0` column at non-zero index resolves by name, not positional id.
        let sorts = ci.resolve_write_sort_orders(&[sort_col("#0")], &schema)?;
        assert_eq!(sorts, vec![expected_sort("#0", true, true)]);

        // Missing column and qualified multipart column name.
        let err = expect_err(
            ci.resolve_write_sort_orders(&[sort_col("missing")], &schema),
            "missing error",
        )?;
        assert!(err.to_string().contains("[UNRESOLVED_COLUMN]"), "{err}");

        let qualified = spec::SortOrder {
            child: Box::new(spec::Expr::UnresolvedAttribute {
                name: spec::ObjectName::from(vec!["t".to_string(), "a".to_string()]),
                plan_id: None,
                is_metadata_column: false,
            }),
            direction: spec::SortDirection::Ascending,
            null_ordering: spec::NullOrdering::Unspecified,
        };
        let err = expect_err(
            ci.resolve_write_sort_orders(&[qualified], &schema),
            "qualified column error",
        )?;
        assert!(err.to_string().contains("[UNRESOLVED_COLUMN]"), "{err}");

        // Duplicate sort column (case-insensitive).
        let err = expect_err(
            ci.resolve_write_sort_orders(&[sort_col("a"), sort_col("A")], &schema),
            "duplicate error",
        )?;
        assert!(err.to_string().contains("[COLUMN_ALREADY_EXISTS]"), "{err}");

        // Unsupported non-column expression.
        let literal_sort = spec::SortOrder {
            child: Box::new(spec::Expr::Literal(spec::Literal::Int32 { value: Some(1) })),
            direction: spec::SortDirection::Ascending,
            null_ordering: spec::NullOrdering::Unspecified,
        };
        let err = expect_err(
            ci.resolve_write_sort_orders(&[literal_sort], &schema),
            "unsupported error",
        )?;
        assert!(
            matches!(err, PlanError::NotSupported(_)),
            "expected NotSupported, got {err}"
        );
        Ok(())
    }

    #[test]
    fn resolve_write_sort_orders_rejects_unorderable_types() -> PlanResult<()> {
        let ctx = SessionContext::new();
        let ci = resolver_with_case_sensitivity(&ctx, false);

        let map_entries = Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
            ])),
            false,
        );
        let variant_field = Field::new(
            "v",
            DataType::Struct(Fields::from(vec![
                variant_metadata_field(DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ])),
            true,
        );

        let schema = Schema::new(vec![
            Field::new("m", DataType::Map(Arc::new(map_entries), false), true),
            variant_field,
            Field::new("iv", DataType::Interval(IntervalUnit::MonthDayNano), true),
        ]);

        for col_name in ["m", "v", "iv"] {
            let err = expect_err(
                ci.resolve_write_sort_orders(&[sort_col(col_name)], &schema),
                &format!("error for {col_name}"),
            )?;
            assert!(
                err.to_string()
                    .contains("[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]"),
                "unexpected error for {col_name}: {err}"
            );
        }
        Ok(())
    }

    #[test]
    fn catalog_table_sort_conversion_and_resolution() -> PlanResult<()> {
        let ctx = SessionContext::new();
        let ci = resolver_with_case_sensitivity(&ctx, false);
        let cs = resolver_with_case_sensitivity(&ctx, true);

        // Default null orderings convert cleanly.
        let default_sorts = vec![
            expected_sort("Id", true, true),
            expected_sort("Val", false, false),
        ];
        let catalog_sorts = PlanResolver::catalog_table_sorts_from_sort_orders(&default_sorts)?;
        assert_eq!(
            catalog_sorts,
            vec![
                CatalogTableSort {
                    column: "Id".to_string(),
                    ascending: true,
                },
                CatalogTableSort {
                    column: "Val".to_string(),
                    ascending: false,
                },
            ]
        );

        // Non-default null ordering is rejected.
        let non_default = vec![expected_sort("Id", true, false)];
        let err = expect_err(
            PlanResolver::catalog_table_sorts_from_sort_orders(&non_default),
            "unsupported null ordering error",
        )?;
        assert!(matches!(err, PlanError::NotSupported(_)), "{err}");

        // Canonicalization against target schema & mergeSchema skip_missing.
        let schema = Schema::new(vec![Field::new("ID", DataType::Int32, false)]);
        let info_sorts = vec![
            CatalogTableSort {
                column: "id".to_string(),
                ascending: true,
            },
            CatalogTableSort {
                column: "missing_col".to_string(),
                ascending: false,
            },
        ];
        let skipped = ci.resolve_catalog_sort_orders(&info_sorts, &schema, true)?;
        assert_eq!(skipped, vec![expected_sort("ID", true, true)]);
        let err = expect_err(
            ci.resolve_catalog_sort_orders(&info_sorts, &schema, false),
            "unresolved column error",
        )?;
        assert!(err.to_string().contains("[UNRESOLVED_COLUMN]"), "{err}");

        // Under caseSensitive=true, cased mismatch is treated as missing.
        let cs_skipped = cs.resolve_catalog_sort_orders(&info_sorts[..1], &schema, true)?;
        assert!(cs_skipped.is_empty());
        let err = expect_err(
            cs.resolve_catalog_sort_orders(&info_sorts[..1], &schema, false),
            "unresolved error",
        )?;
        assert!(err.to_string().contains("[UNRESOLVED_COLUMN]"), "{err}");

        // Exact canonical catalog name selects `"x"` unambiguously even under caseSensitive=false.
        let dual_schema = Schema::new(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("X", DataType::Int32, false),
        ]);
        let exact_sort = vec![CatalogTableSort {
            column: "x".to_string(),
            ascending: true,
        }];
        let ci_exact = ci.resolve_catalog_sort_orders(&exact_sort, &dual_schema, false)?;
        assert_eq!(ci_exact, vec![expected_sort("x", true, true)]);
        let cs_exact = cs.resolve_catalog_sort_orders(&exact_sort, &dual_schema, false)?;
        assert_eq!(cs_exact, vec![expected_sort("x", true, true)]);

        // Duplicate exact names remain ambiguous regardless of case sensitivity.
        let dup_exact_schema = Schema::new(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("x", DataType::Int32, false),
        ]);
        let err = expect_err(
            ci.resolve_catalog_sort_orders(&exact_sort, &dup_exact_schema, false),
            "duplicate exact ambiguity error",
        )?;
        assert!(err.to_string().contains("[AMBIGUOUS_REFERENCE]"), "{err}");
        assert!(err.to_string().contains("2 matches"), "{err}");

        // Non-exact catalog name against `(Id, ID)` under caseSensitive=false remains ambiguous.
        let non_exact_schema = Schema::new(vec![
            Field::new("Id", DataType::Int32, false),
            Field::new("ID", DataType::Int32, false),
        ]);
        let non_exact_sort = vec![CatalogTableSort {
            column: "id".to_string(),
            ascending: true,
        }];
        let err = expect_err(
            ci.resolve_catalog_sort_orders(&non_exact_sort, &non_exact_schema, false),
            "case-insensitive non-exact ambiguity error",
        )?;
        assert!(err.to_string().contains("[AMBIGUOUS_REFERENCE]"), "{err}");
        assert!(err.to_string().contains("2 matches"), "{err}");
        Ok(())
    }

    #[test]
    fn resolve_existing_table_write_sort_orders_uses_table_schema_for_omitted_columns()
    -> PlanResult<()> {
        let ctx = SessionContext::new();
        let ci = resolver_with_case_sensitivity(&ctx, false);

        let mut info = table_info_with_sort(
            None,
            vec![CatalogTableSort {
                column: "b".to_string(),
                ascending: true,
            }],
        );
        info.format = "delta".to_string();
        info.columns = vec![
            test_column("a", DataType::Int32, false),
            test_column("b", DataType::Int32, true),
        ];

        // Input schema omits nullable sort column `b`; resolution uses `info.schema()`.
        let input_schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let user_sort =
            ci.resolve_existing_table_write_sort_orders(&[sort_col("B")], &info, &input_schema)?;
        assert_eq!(user_sort, vec![expected_sort("b", true, true)]);
        assert!(info.is_empty_or_equivalent_bucketing(&None, &user_sort, false));

        // When `info.columns` is empty, fallback resolves against `input_schema`.
        let empty_cols_info = table_info_with_sort(None, vec![]);
        let fallback_sort = ci.resolve_existing_table_write_sort_orders(
            &[sort_col("A")],
            &empty_cols_info,
            &input_schema,
        )?;
        assert_eq!(fallback_sort, vec![expected_sort("a", true, true)]);
        Ok(())
    }

    #[test]
    fn is_empty_or_equivalent_bucketing_case_sensitivity_and_null_order() {
        let info = table_info_with_sort(
            Some(CatalogTableBucketBy {
                columns: vec!["Ä".to_string()],
                num_buckets: 4,
            }),
            vec![CatalogTableSort {
                column: "Ä".to_string(),
                ascending: true,
            }],
        );
        let unicode_bucket = Some(BucketBy {
            columns: vec!["ä".to_string()],
            num_buckets: 4,
        });
        let unicode_sort_default = vec![expected_sort("ä", true, true)];
        let unicode_sort_non_default_nulls = vec![expected_sort("ä", true, false)];
        let exact_bucket = Some(BucketBy {
            columns: vec!["Ä".to_string()],
            num_buckets: 4,
        });
        let exact_sort = vec![expected_sort("Ä", true, true)];

        // Case-insensitive matches Unicode case folding with default null order.
        assert!(info.is_empty_or_equivalent_bucketing(
            &unicode_bucket,
            &unicode_sort_default,
            false,
        ));
        // Non-default null order never compares equal to CatalogTableSort.
        assert!(!info.is_empty_or_equivalent_bucketing(
            &unicode_bucket,
            &unicode_sort_non_default_nulls,
            false,
        ));
        // Case-sensitive requires exact match.
        assert!(!info.is_empty_or_equivalent_bucketing(
            &unicode_bucket,
            &unicode_sort_default,
            true,
        ));
        assert!(info.is_empty_or_equivalent_bucketing(&exact_bucket, &exact_sort, true));
    }
}
