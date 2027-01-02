// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion_common::nested_struct::{
    requires_nested_struct_cast, validate_data_type_compatibility,
};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, ScalarValue, TableReference};
use datafusion_expr::expr::{FieldMetadata, Sort};
use datafusion_expr::expr_rewriter::unnormalize_col;
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, Operator,
    Projection, ScalarUDF, SubqueryAlias, col, lit, when,
};
use sail_catalog::command::{CatalogCommand, staged_lake_source_create_table_info};
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::lakehouse::{
    DeltaInPlaceReplaceRequest, ExistingDeltaReplaceTarget, LakehouseCapability,
    LakehouseCreateRequest,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    CatalogPartitionField, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
    PartitionTransform,
};
use sail_common::spec::{self, DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableSort, LakehouseExecutionContext, LakehouseOperation,
    TableAccessCleanup, TableAccessCleanupGuard, TableColumnStatus, TableKind, TableStatus,
    canonical_storage_scheme, same_storage_location,
};
use sail_common_datafusion::column_features::{
    ColumnFeatures, ColumnFeaturesBuilder, SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY,
};
use sail_common_datafusion::datasource::{
    BucketBy, CatalogFileCommit, DataSourceRegistry, DeltaAppendPredicate, OptionLayer, SinkInfo,
    SinkMode, SourceInfo, TableDefinitionReplace, find_path_in_options, find_write_option,
    is_lakehouse_format,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    LakeSource, LakeSourceCreateTableColumn, apply_lake_source_metadata_to_table_status,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::metadata::{
    TYPE_METADATA_KEYS, cast_output_nullable, cast_with_type_metadata, explicit_cast_target_field,
    fields_have_same_logical_type, sync_top_level_type_metadata, type_metadata,
};
use sail_common_datafusion::rename::logical_plan::rename_logical_plan;
use sail_common_datafusion::rename::schema::rename_schema;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::session::job::AccessCleanupNode;
use sail_common_datafusion::time_truncate::truncate_time_expr_if_needed;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_data_source::listing::catalog_commit::same_catalog_write_location;
use sail_data_source::listing::format_partition_scalar_value;
use sail_data_source::options::parsers::parse_bool;
use sail_data_source::{parse_absolute_directory_url, resolve_catalog_writer_url};
use sail_function::scalar::datetime::timestamp_cast::session_wall_clock;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::r#struct::struct_rename::{
    can_cast_struct_for_coercion, can_cast_struct_positionally, cast_struct_positionally,
    cast_struct_positionally_to_field,
};
use sail_logical_optimizer::type_coercion::coerce_expr_to_target_field;
use sail_logical_plan::barrier::BarrierNode;

use super::delta::parse_delta_generation_expr;
use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::query::visit_expression_with_lambda_scope;
use crate::resolver::state::PlanResolverState;
use crate::shared_cte::exists_in_plan_or_cte_definitions;

struct ExistingTableWrite<'a> {
    existing: &'a TableInfo,
    table: &'a spec::ObjectName,
    mode: &'a mut WriteMode,
    column_match: WriteColumnMatch,
    has_table_properties: bool,
}

struct ConcurrentCreateContext<'a> {
    manager: &'a CatalogManager,
    catalog_table: &'a [String],
    table: &'a spec::ObjectName,
    mode: &'a mut WriteMode,
    allow_lake_relation: bool,
    column_match: WriteColumnMatch,
    has_table_properties: bool,
    original_sink_options: Option<Vec<OptionLayer>>,
    original_write_format: Option<String>,
    input: LogicalPlan,
    access_cleanups: &'a mut TableAccessCleanupGuard,
}

enum ConcurrentAlreadyExistsOutcome {
    Ignore(LogicalPlan),
    Append {
        plan: LogicalPlan,
        catalog_table: Option<Vec<String>>,
    },
}

struct ResolvedTableInfo {
    info: TableInfo,
    status: TableStatus,
    execution: LakehouseExecutionContext,
    has_committed_storage_metadata: bool,
}

fn apply_existing_table_to_sink(
    existing: &TableInfo,
    table: &spec::ObjectName,
    sink_info: &mut SinkInfo,
    write_format: &mut String,
) -> PlanResult<()> {
    if sink_info.partition_by.is_empty()
        || (!existing.format.eq_ignore_ascii_case("iceberg")
            && !existing.format.eq_ignore_ascii_case("delta"))
    {
        sink_info.partition_by = existing.partition_by.clone();
    }
    sink_info.sort_order = existing.sort_by.iter().cloned().map(|x| x.into()).collect();
    sink_info.bucket_by = existing.bucket_by.clone().map(|x| x.into());
    let location = existing
        .location
        .clone()
        .ok_or_else(|| PlanError::invalid(format!("table does not have a location: {table:?}")))?;
    sink_info.options.push(OptionLayer::OptionList {
        items: vec![("path".to_string(), location)],
    });
    if !existing.write_options.is_empty() {
        sink_info.options.push(OptionLayer::OptionList {
            items: existing.write_options.clone(),
        });
    }
    *write_format = existing.format.clone();
    sink_info.options.insert(
        0,
        OptionLayer::TablePropertyList {
            items: existing.properties.clone(),
        },
    );
    Ok(())
}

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
    /// Replace target rows for which at least one source row satisfies a predicate.
    ReplaceOn(ReplaceOn),
    /// Replace existing Delta rows with matching source keys, then insert every source row.
    ReplaceUsing {
        columns: Vec<String>,
        source_keys: Vec<FieldRef>,
    },
}

pub(super) enum ReplaceOn {
    Unresolved {
        condition: Box<spec::ExprWithSource>,
        target_alias: Option<String>,
    },
    Resolved {
        condition: Box<ExprWithSource>,
        source: Arc<DFSchema>,
        originals: Vec<(Column, String)>,
    },
}

impl WriteMode {
    pub(super) fn is_replace_matching(&self) -> bool {
        matches!(self, Self::ReplaceUsing { .. } | Self::ReplaceOn(_))
    }

    fn replace_matching_keys(&self) -> Option<&[String]> {
        match self {
            Self::ReplaceUsing { columns, .. } => Some(columns),
            Self::ReplaceOn(_) => Some(&[]),
            _ => None,
        }
    }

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
    DeltaPath {
        path: String,
        overwrite_predicate: Option<Expr>,
    },
    Table {
        table: spec::ObjectName,
        column_match: WriteColumnMatch,
    },
}

#[derive(Clone)]
#[expect(clippy::enum_variant_names)]
pub(super) enum WriteColumnMatch {
    ByPosition,
    ByName,
    ByColumns {
        columns: Vec<spec::Identifier>,
        by_name: bool,
    },
}

impl WriteColumnMatch {
    pub(super) fn allows_positional_struct_cast(&self) -> bool {
        match self {
            Self::ByPosition => true,
            Self::ByName => false,
            Self::ByColumns { by_name, .. } => !by_name,
        }
    }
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
    cluster_by: Option<Vec<spec::ObjectName>>,
    pub(super) options: Vec<OptionLayer>,
    table_properties: Vec<(String, String)>,
    use_table_property_location: bool,
    table_comment: Option<String>,
    table_is_external: bool,
    pub(super) sql_insert: bool,
    metadata_only: bool,
    write_v2_create_replace: bool,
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
            cluster_by: None,
            options: vec![],
            table_properties: vec![],
            use_table_property_location: false,
            table_comment: None,
            table_is_external: false,
            sql_insert: false,
            metadata_only: false,
            write_v2_create_replace: false,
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

    pub fn with_metadata_only(mut self) -> Self {
        self.metadata_only = true;
        self
    }

    pub fn with_write_v2_create_replace(mut self) -> Self {
        self.write_v2_create_replace = true;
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

    pub fn with_cluster_by(mut self, cluster_by: Option<Vec<spec::ObjectName>>) -> Self {
        self.cluster_by = cluster_by;
        self
    }

    /// Appends a set of write options to the builder.
    pub fn with_options(mut self, options: Vec<(String, String)>) -> Self {
        self.options
            .push(OptionLayer::OptionList { items: options });
        self
    }

    /// Sets the table properties to apply when creating the target table.
    pub fn with_table_properties(mut self, properties: Vec<(String, String)>) -> Self {
        self.table_properties = properties;
        self
    }

    pub fn with_write_to_properties(mut self, properties: Vec<(String, String)>) -> Self {
        self.table_properties = properties;
        self.use_table_property_location = true;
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

pub(super) fn same_write_location(format: &str, left: &str, right: &str) -> PlanResult<bool> {
    if left == right {
        return Ok(true);
    }
    if format.eq_ignore_ascii_case("iceberg") {
        let parse = |value: &str| {
            parse_absolute_directory_url(value).ok_or_else(|| {
                PlanError::invalid(format!(
                    "Iceberg table location must be an absolute path or URL: {value}"
                ))
            })
        };
        Ok(parse(left)? == parse(right)?)
    } else {
        Ok(same_catalog_write_location(left, right)?)
    }
}

impl PlanResolver<'_> {
    /// V1 insertInto assigns by position and V2 writeTo assigns by name, including
    /// when the existing table is specified by a Delta path.
    pub(super) async fn resolve_dataframe_insert(
        &self,
        input: LogicalPlan,
        table: spec::ObjectName,
        mode: WriteMode,
        column_match: WriteColumnMatch,
        builder: WritePlanBuilder,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if (mode.is_replace_matching() || Self::is_delta_layout_write(&builder.options))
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
                column_match,
                builder,
                state,
            ))
            .await;
        }
        let builder = builder.with_mode(mode).with_target(WriteTarget::Table {
            table,
            column_match,
        });
        Box::pin(self.resolve_write_with_builder(input, builder, state)).await
    }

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
            mut table_properties,
            use_table_property_location,
            table_comment,
            table_is_external,
            sql_insert,
            metadata_only,
            write_v2_create_replace,
            identity_columns_to_track,
        } = builder;

        let Some(mut mode) = mode else {
            return Err(PlanError::internal("mode is required for write builder"));
        };
        let Some(target) = target else {
            return Err(PlanError::internal("target is required for write builder"));
        };
        let cluster_by = cluster_by.map(|cols| {
            cols.into_iter()
                .map(Vec::<String>::from)
                .collect::<Vec<_>>()
        });
        if cluster_by.is_some() {
            if !partition_by.is_empty() {
                return Err(PlanError::invalid(
                    "Cannot specify both PARTITIONED BY and CLUSTER BY",
                ));
            }
            if bucket_by.is_some() {
                return Err(PlanError::invalid(
                    "Cannot specify both CLUSTERED BY and CLUSTER BY",
                ));
            }
        }
        let input_schema = input.schema().inner().clone();
        let is_data_source_target = matches!(target, WriteTarget::DataSource);
        let by_name = is_data_source_target
            || matches!(
                &target,
                WriteTarget::Table {
                    column_match: WriteColumnMatch::ByName,
                    ..
                }
            );
        let is_overwrite_candidate = matches!(mode, WriteMode::Truncate)
            || matches!(
                (&target, &mode),
                (WriteTarget::DataSource, WriteMode::Replace { .. })
            );
        let use_session_overwrite_mode =
            self.config.dynamic_partition_overwrite && is_overwrite_candidate;
        let mut write_format = format.unwrap_or_default();
        let mut sink_info = SinkInfo {
            input: input.clone(),
            identity_columns_to_track,
            delta_append_predicate: None,
            delta_retry_validation_error: None,
            sql_insert,
            metadata_only,
            // The mode will be set later so the value here is just a placeholder.
            mode: SinkMode::ErrorIfExists,
            partition_by: partition_by.clone(),
            sort_order: self
                .resolve_sort_orders(sort_by.clone(), true, input.schema(), state)
                .await?,
            bucket_by: self.resolve_write_bucket_by(bucket_by.clone())?,
            cluster_by: cluster_by.clone(),
            options,
            lakehouse_table: None,
            snapshot_pins: None,
            overwrite_static_partition: vec![],
            catalog_commit: None,
        };
        let mut preconditions = vec![];
        let mut skip_preconditions_on_empty_exec = false;
        let mut table_replacement = None;
        let mut staged_create = None;
        let mut table_definition_replace = None;
        let mut access_cleanups = TableAccessCleanupGuard::default();
        let mut target_catalog_table: Option<Vec<String>> = None;
        let mut is_existing_catalog_table = false;
        let mut existing_table_columns: Option<Vec<TableColumnStatus>> = None;
        let mut listing_static_values = vec![];
        let mut static_overwrite = false;
        let mut deferred_create_table_json: Option<String> = None;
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
                sink_info.partition_by = Self::resolve_partition_columns_against_schema(
                    sink_info.partition_by,
                    input_schema.as_ref(),
                    self.config.case_sensitive,
                )?;
                if !matches!(&mode, WriteMode::ErrorIfExists | WriteMode::IgnoreIfExists) {
                    input = self
                        .rewrite_data_source_delta_table_features(
                            input,
                            &write_format,
                            &mut mode,
                            &mut sink_info,
                            state,
                        )
                        .await?;
                }
                let schema_for_cond = matches!(mode, WriteMode::TruncateIf { .. })
                    .then(|| input.schema().inner().clone());
                sink_info.mode = self
                    .resolve_write_mode(
                        mode,
                        schema_for_cond.as_deref(),
                        &write_format,
                        &sink_info.options,
                        &mut input,
                        state,
                    )
                    .await?;
            }
            WriteTarget::DeltaPath {
                path,
                overwrite_predicate,
            } => {
                write_format = "delta".to_string();
                sink_info.options.push(OptionLayer::OptionList {
                    items: vec![("path".to_string(), path.clone())],
                });
                let mut effective_properties = table_properties.clone();
                if let Some(comment) = &table_comment
                    && !effective_properties
                        .iter()
                        .any(|(k, _)| k.eq_ignore_ascii_case("comment"))
                {
                    effective_properties.push(("comment".to_string(), comment.clone()));
                }
                if !effective_properties.is_empty() {
                    sink_info.options.push(OptionLayer::TablePropertyList {
                        items: effective_properties,
                    });
                }
                sink_info.partition_by = Self::resolve_partition_columns_against_schema(
                    sink_info.partition_by,
                    input_schema.as_ref(),
                    self.config.case_sensitive,
                )?;
                sink_info.mode = match mode {
                    WriteMode::Replace { error_if_absent } => {
                        if error_if_absent {
                            let registry = self.ctx.extension::<DataSourceRegistry>()?;
                            let lake_source = registry.get_lake_source("delta")?;
                            lake_source
                                .infer_metadata(
                                    &self.ctx.state(),
                                    SourceInfo {
                                        paths: vec![path.clone()],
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
                                .map_err(|_| {
                                    PlanError::analysis(format!(
                                        "[TABLE_OR_VIEW_NOT_FOUND] The table delta.`{path}` cannot be found"
                                    ))
                                })?;
                        }
                        let columns = Self::table_columns_from_format_schema(input_schema.as_ref())
                            .iter()
                            .map(LakeSourceCreateTableColumn::from)
                            .collect();
                        SinkMode::ReplaceTableDefinition(Box::new(TableDefinitionReplace {
                            columns,
                            comment: table_comment,
                            properties: table_properties,
                            partition_by: sink_info.partition_by.clone(),
                            replace_metadata: true,
                            existing_catalog_schema: None,
                        }))
                    }
                    _ if overwrite_predicate.is_some() => SinkMode::OverwriteIf {
                        condition: Box::new(ExprWithSource::new(
                            overwrite_predicate.unwrap_or_else(|| lit(true)),
                            None,
                        )),
                    },
                    other => {
                        let schema_for_cond = matches!(other, WriteMode::TruncateIf { .. })
                            .then_some(input_schema.as_ref());
                        self.resolve_write_mode(
                            other,
                            schema_for_cond,
                            &write_format,
                            &sink_info.options,
                            &mut input,
                            state,
                        )
                        .await?
                    }
                };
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
                        | WriteMode::ReplaceUsing { .. }
                        | WriteMode::ReplaceOn(_)
                        | WriteMode::TruncatePartitions
                );
                let access_operation = match mode {
                    WriteMode::ErrorIfExists | WriteMode::IgnoreIfExists => {
                        LakehouseOperation::Read
                    }
                    WriteMode::Append { .. }
                    | WriteMode::Replace { .. }
                    | WriteMode::SaveAsTableOverwrite { .. }
                    | WriteMode::Truncate
                    | WriteMode::TruncateIf { .. }
                    | WriteMode::ReplaceUsing { .. }
                    | WriteMode::ReplaceOn(_)
                    | WriteMode::TruncatePartitions => LakehouseOperation::Write,
                };
                let resolved_info = self
                    .resolve_table_info_with_relation(
                        &table,
                        allow_lake_relation,
                        access_operation,
                        state,
                    )
                    .await?;
                let info = resolved_info.as_ref().map(|resolved| &resolved.info);
                let effective_is_delta = if !write_format.is_empty() {
                    write_format.eq_ignore_ascii_case("delta")
                } else if let Some(info) = info {
                    info.format.eq_ignore_ascii_case("delta")
                } else {
                    self.config
                        .default_table_file_format
                        .eq_ignore_ascii_case("delta")
                };
                // Non-overwrite saveAsTable uses CREATE TABLE when the target is
                // absent. Reject replaceOn before reserving or publishing a table.
                let creates_missing_table = info.is_none()
                    && matches!(
                        mode,
                        WriteMode::ErrorIfExists
                            | WriteMode::IgnoreIfExists
                            | WriteMode::Append {
                                error_if_absent: false
                            }
                    );
                // `REPLACE TABLE ... AS SELECT` and DataFrameWriterV2 `replace` / `createOrReplace`
                // replace the table's definition together with its data; V1 `saveAsTable(overwrite)`
                // replaces only the data.
                let is_table_replace = matches!(mode, WriteMode::Replace { .. });
                let defines_table = write_v2_create_replace || is_table_replace;
                if effective_is_delta
                    && ((defines_table
                        && find_write_option(&sink_info.options, "replaceUsing").is_some())
                        || ((defines_table || creates_missing_table)
                            && find_write_option(&sink_info.options, "replaceOn").is_some()))
                {
                    return Err(PlanError::analysis(
                        "[DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING] DataFrame Writer V2 create()/replace()/createOrReplace() cannot be used with the `replaceOn` or `replaceUsing` option for Delta tables.",
                    ));
                }
                let replace_table_metadata = info.is_some() && is_table_replace;
                let mut v1_delta_in_place_overwrite = false;
                let mut v1_delta_overwrite_schema = false;
                let mut v1_delta_dynamic_partition_overwrite = false;
                let mut v1_delta_has_ratified_commits = false;
                let mode = if let Some(info) = info {
                    self.resolve_delta_layout_mode(mode, info, &sink_info.options)?
                } else {
                    mode
                };
                let mut mode = match mode {
                    WriteMode::SaveAsTableOverwrite { ref replace_where } => {
                        let matching_delta = resolved_info.as_ref().filter(|resolved| {
                            resolved.info.format.eq_ignore_ascii_case("delta")
                                && (write_format.is_empty()
                                    || write_format.eq_ignore_ascii_case("delta"))
                        });
                        if let Some(resolved) = matching_delta {
                            let requested_location =
                                find_write_option(&sink_info.options, "path").map(str::to_string);
                            if requested_location
                                .as_ref()
                                .is_some_and(|path| path.trim().is_empty())
                            {
                                return Err(PlanError::invalid("table path cannot be empty"));
                            }
                            let manager = self.ctx.extension::<CatalogManager>()?;
                            let catalog_table = match resolved.info.catalog_table.clone() {
                                Some(ct) => ct,
                                None => {
                                    manager.resolve_fully_qualified_object_name(table.parts())?
                                }
                            };
                            let has_ratified_commits = manager.has_lakehouse_capability(
                                &catalog_table,
                                LakehouseCapability::DeltaRatifiedCommits,
                            )?;
                            v1_delta_has_ratified_commits = has_ratified_commits;
                            if let Some(requested) = requested_location.as_deref() {
                                if has_ratified_commits {
                                    if let TableKind::Table {
                                        is_external,
                                        location: existing_loc,
                                        ..
                                    } = &resolved.status.kind
                                    {
                                        if !is_external {
                                            return Err(PlanError::invalid(
                                                "Cannot specify a custom location when overwriting a managed table",
                                            ));
                                        }
                                        if let Some(existing_loc) = existing_loc.as_deref()
                                            && !same_storage_location(requested, existing_loc)
                                        {
                                            return Err(PlanError::unsupported(
                                                "relocating an existing table during replacement",
                                            ));
                                        }
                                    }
                                } else if let Some(existing_loc) = resolved.info.location.as_deref()
                                    && !same_write_location("delta", requested, existing_loc)?
                                {
                                    return Err(PlanError::unsupported(
                                        "relocating an existing table during replacement",
                                    ));
                                }
                            }
                            let (_, overwrite_schema) =
                                Self::delta_schema_options(&sink_info.options, &mode)?;
                            let dynamic_partition_overwrite =
                                Self::resolve_delta_partition_overwrite_mode(
                                    &sink_info.options,
                                    self.config.dynamic_partition_overwrite,
                                )?;
                            if dynamic_partition_overwrite
                                && overwrite_schema
                                && replace_where.is_none()
                                && (!partition_by.is_empty()
                                    || !resolved.info.partition_by.is_empty())
                            {
                                return Err(PlanError::invalid(
                                    "[DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot use overwriteSchema with dynamic partition overwrite mode",
                                ));
                            }
                            match replace_where {
                                Some(predicate) => WriteMode::truncate_where(predicate.clone())?,
                                None if !resolved.has_committed_storage_metadata
                                    && (resolved.info.columns.is_empty()
                                        || has_ratified_commits) =>
                                {
                                    v1_delta_in_place_overwrite = true;
                                    v1_delta_overwrite_schema = overwrite_schema
                                        && resolved.info.format.eq_ignore_ascii_case("delta");
                                    WriteMode::Truncate
                                }
                                None if !overwrite_schema => {
                                    v1_delta_in_place_overwrite = true;
                                    v1_delta_dynamic_partition_overwrite =
                                        dynamic_partition_overwrite
                                            && !resolved.info.partition_by.is_empty();
                                    if v1_delta_dynamic_partition_overwrite {
                                        WriteMode::TruncatePartitions
                                    } else {
                                        WriteMode::Truncate
                                    }
                                }
                                None => {
                                    v1_delta_in_place_overwrite = true;
                                    v1_delta_overwrite_schema = true;
                                    WriteMode::Truncate
                                }
                            }
                        } else {
                            WriteMode::Replace {
                                error_if_absent: false,
                            }
                        }
                    }
                    mode => mode,
                };
                let is_replace = matches!(mode, WriteMode::Replace { .. });

                // Return early if the target exists and the mode says to skip
                if matches!(mode, WriteMode::IgnoreIfExists) && info.is_some() {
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
                        | WriteMode::ReplaceUsing { .. }
                        | WriteMode::ReplaceOn(_)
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
                        | WriteMode::ReplaceUsing { .. }
                        | WriteMode::ReplaceOn(_)
                        | WriteMode::TruncatePartitions
                );
                if !use_existing && info.as_ref().is_some_and(|i| !i.write_options.is_empty()) {
                    return Err(PlanError::invalid(
                        "Cannot create or replace a branch or table selector",
                    ));
                }
                if let Some(resolved) = resolved_info.as_ref().filter(|r| {
                    v1_delta_in_place_overwrite
                        && ((!r.has_committed_storage_metadata
                            && (r.info.columns.is_empty() || v1_delta_has_ratified_commits))
                            || v1_delta_overwrite_schema)
                }) {
                    if !table_properties.is_empty() {
                        return Err(PlanError::invalid(
                            "cannot specify table properties when writing to an existing table",
                        ));
                    }
                    is_existing_catalog_table = resolved.info.catalog_table.is_some();
                    target_catalog_table = resolved.info.catalog_table.clone();
                    write_format = resolved.info.format.clone();
                    let resolved_partitions = Self::resolve_partition_columns_against_schema(
                        partition_by,
                        input.schema().inner().as_ref(),
                        self.config.case_sensitive,
                    )?;
                    sink_info.partition_by = resolved_partitions;
                    if v1_delta_overwrite_schema {
                        let effective_partition_by: Vec<String> = sink_info
                            .partition_by
                            .iter()
                            .map(|p| p.column.clone())
                            .collect();
                        input = self
                            .apply_retained_delta_check_constraints(
                                input,
                                &resolved.info.properties,
                                &effective_partition_by,
                                state,
                            )
                            .await?;
                    }
                    let requested_location =
                        find_write_option(&sink_info.options, "path").map(str::to_string);
                    let existing_location = resolved.info.location.clone().ok_or_else(|| {
                        PlanError::invalid(format!("table does not have a location: {table:?}"))
                    })?;
                    sink_info.options.insert(
                        0,
                        OptionLayer::TablePropertyList {
                            items: resolved.info.properties.clone(),
                        },
                    );
                    sink_info.options.push(OptionLayer::OptionList {
                        items: vec![("path".to_string(), existing_location.clone())],
                    });
                    if let Some(catalog_table) = resolved.info.catalog_table.as_ref() {
                        let manager = self.ctx.extension::<CatalogManager>()?;
                        if manager.has_lakehouse_capability(
                            catalog_table,
                            LakehouseCapability::DeltaRatifiedCommits,
                        )? {
                            self.populate_v1_delta_table_definition_replace(
                                &manager,
                                catalog_table,
                                resolved,
                                input.schema().inner().as_ref(),
                                requested_location.as_deref(),
                                &mut sink_info,
                                &mut table_definition_replace,
                            )
                            .await?;
                        }
                    }
                } else if let Some(info) = info.as_ref().filter(|_| use_existing) {
                    is_existing_catalog_table = true;
                    target_catalog_table = Some(info.catalog_table.clone().unwrap_or_else(|| {
                        table
                            .parts()
                            .iter()
                            .map(|part| part.as_ref().to_string())
                            .collect()
                    }));
                    if !sink_info.partition_by.is_empty()
                        && info.format.eq_ignore_ascii_case("delta")
                    {
                        sink_info.partition_by = Self::resolve_partition_columns_against_schema(
                            sink_info.partition_by,
                            input.schema().inner().as_ref(),
                            self.config.case_sensitive,
                        )?;
                    }
                    let registry = self.ctx.extension::<DataSourceRegistry>()?;
                    let is_listing_table = registry
                        .get_data_source_if_registered(&info.format)?
                        .is_some_and(|source| source.supports_registered_partitions());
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
                        if is_listing_table {
                            static_overwrite = matches!(mode, WriteMode::Truncate);
                            for field in &info.partition_by {
                                if let Some(value) = static_values.get(&field.column) {
                                    let column = info
                                        .columns
                                        .iter()
                                        .find(|col| col.name == field.column)
                                        .ok_or_else(|| {
                                            PlanError::internal(format!(
                                                "partition column missing from table schema: {}",
                                                field.column
                                            ))
                                        })?;
                                    listing_static_values
                                        .push(Some((column.field(), value.clone())));
                                } else {
                                    listing_static_values.push(None);
                                }
                            }
                        } else if matches!(mode, WriteMode::Truncate) && !use_session_overwrite_mode
                        {
                            partition_predicate = Self::static_partition_predicate(static_values);
                        }
                    }
                    input = self
                        .apply_existing_table_write(
                            input,
                            ExistingTableWrite {
                                existing: info,
                                table: &table,
                                mode: &mut mode,
                                column_match,
                                has_table_properties: !table_properties.is_empty(),
                            },
                            &mut sink_info,
                            &mut write_format,
                            state,
                        )
                        .await?;
                    if v1_delta_in_place_overwrite
                        && let Some(resolved) = resolved_info.as_ref()
                        && let Some(catalog_table) = resolved.info.catalog_table.as_ref()
                    {
                        let manager = self.ctx.extension::<CatalogManager>()?;
                        if manager.has_lakehouse_capability(
                            catalog_table,
                            LakehouseCapability::DeltaRatifiedCommits,
                        )? {
                            let requested_location =
                                find_write_option(&sink_info.options, "path").map(str::to_string);
                            self.populate_v1_delta_table_definition_replace(
                                &manager,
                                catalog_table,
                                resolved,
                                input.schema().inner().as_ref(),
                                requested_location.as_deref(),
                                &mut sink_info,
                                &mut table_definition_replace,
                            )
                            .await?;
                            if v1_delta_dynamic_partition_overwrite {
                                sink_info.options.push(OptionLayer::OptionList {
                                    items: vec![(
                                        "partitionOverwriteMode".to_string(),
                                        "dynamic".to_string(),
                                    )],
                                });
                            }
                        }
                    }
                } else {
                    // Create or replace the table
                    let mut original_sink_options = matches!(
                        mode,
                        WriteMode::Append {
                            error_if_absent: false
                        }
                    )
                    .then(|| sink_info.options.clone());
                    let mut original_write_format = matches!(
                        mode,
                        WriteMode::Append {
                            error_if_absent: false
                        }
                    )
                    .then(|| write_format.clone());
                    if write_format.is_empty() {
                        if let Some(format) = info.as_ref().map(|x| &x.format) {
                            write_format = format.clone();
                        } else {
                            write_format = self.config.default_table_file_format.clone();
                        }
                    }
                    let mut requested_location =
                        find_write_option(&sink_info.options, "path").map(str::to_string);
                    // Spark reserves the exact property "location". Lakehouse catalogs use it as a destination.
                    if use_table_property_location
                        && let Some(index) = table_properties
                            .iter()
                            .position(|(key, _)| key == "location")
                    {
                        let (_, location) = table_properties.remove(index);
                        if is_lakehouse_format(&write_format) {
                            requested_location.get_or_insert(location);
                        }
                    }
                    if requested_location
                        .as_ref()
                        .is_some_and(|path| path.trim().is_empty())
                    {
                        return Err(PlanError::invalid("table path cannot be empty"));
                    }
                    let has_table_properties = !table_properties.is_empty();
                    let write_options_had_location = requested_location.is_some();
                    let replace_table_properties =
                        is_table_replace.then(|| table_properties.clone());
                    sink_info.options.insert(
                        0,
                        OptionLayer::TablePropertyList {
                            items: table_properties,
                        },
                    );
                    let manager = self.ctx.extension::<CatalogManager>()?;
                    let catalog_table =
                        match info.as_ref().and_then(|info| info.catalog_table.clone()) {
                            Some(catalog_table) => catalog_table,
                            None => manager.resolve_fully_qualified_object_name(table.parts())?,
                        };
                    target_catalog_table = Some(catalog_table.clone());
                    let registry = self.ctx.extension::<DataSourceRegistry>()?;
                    let data_source = registry.get_data_source_if_registered(&write_format)?;
                    // Append to an unregistered location still needs the existing-file
                    // checks in the regular partition commit path.
                    let registered_file_create = !matches!(mode, WriteMode::Append { .. })
                        && data_source
                            .as_ref()
                            .is_some_and(|source| source.supports_registered_partitions())
                        && manager.tracks_file_partitions(&catalog_table)?;
                    // A name conflict takes precedence over any managed-location checks.
                    if registered_file_create {
                        if let Some(existing) = &resolved_info {
                            if !is_replace {
                                return Err(CatalogError::AlreadyExists(
                                    CatalogObject::Table,
                                    existing.status.name.clone(),
                                )
                                .into());
                            }
                            if !registry
                                .get_data_source_if_registered(&existing.info.format)?
                                .is_some_and(|source| source.supports_registered_partitions())
                            {
                                return Err(PlanError::unsupported(format!(
                                    "replacing existing '{}' table with '{}' format",
                                    existing.info.format, write_format
                                )));
                            }
                        } else {
                            match manager.get_view(&catalog_table).await {
                                Ok(_) if matches!(mode, WriteMode::IgnoreIfExists) => {
                                    return Ok(LogicalPlanBuilder::empty(false).build()?);
                                }
                                Ok(view) => {
                                    return Err(CatalogError::AlreadyExists(
                                        CatalogObject::View,
                                        view.name,
                                    )
                                    .into());
                                }
                                Err(CatalogError::NotFound(CatalogObject::View, _)) => {}
                                Err(e) => return Err(e.into()),
                            }
                        }
                    }
                    let is_delta = write_format.eq_ignore_ascii_case("delta");
                    let has_delta_ratified_commits = is_delta
                        && manager.has_lakehouse_capability(
                            &catalog_table,
                            LakehouseCapability::DeltaRatifiedCommits,
                        )?;
                    let uses_delta_in_place_replace = is_delta
                        && is_replace
                        && resolved_info.is_some()
                        && has_delta_ratified_commits;
                    let stage_delta_replace = is_delta && is_replace && !has_delta_ratified_commits;
                    let (table_location, mut location_reservation) =
                        if let Some(location) = info.as_ref().and_then(|x| x.location.as_ref()) {
                            if !uses_delta_in_place_replace
                                && !stage_delta_replace
                                && is_replace
                                && let Some(requested) = requested_location.as_deref()
                                && !same_write_location(&write_format, requested, location)?
                            {
                                return Err(PlanError::unsupported(
                                    "relocating an existing table during replacement",
                                ));
                            }
                            (location.clone(), None)
                        } else if let Some(requested) = requested_location.clone() {
                            (requested, None)
                        } else {
                            let default_target = spec::ObjectName::from(catalog_table.clone());
                            self.resolve_default_table_location(&default_target).await?
                        };
                    sink_info.options.push(OptionLayer::OptionList {
                        items: vec![("path".to_string(), table_location.clone())],
                    });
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
                    let create_mode = match &mode {
                        WriteMode::Append { .. } | WriteMode::IgnoreIfExists => {
                            CreateTableMode::CreateIfNotExists
                        }
                        WriteMode::Replace {
                            error_if_absent: true,
                        } => CreateTableMode::Replace,
                        WriteMode::Replace {
                            error_if_absent: false,
                        } => CreateTableMode::CreateOrReplace,
                        // ErrorIfExists
                        _ => CreateTableMode::Create,
                    };
                    let is_iceberg = write_format.eq_ignore_ascii_case("iceberg");
                    let columns: Vec<CreateTableColumnOptions> = input
                        .schema()
                        .inner()
                        .fields()
                        .iter()
                        .map(|f| {
                            if is_iceberg || is_delta {
                                nullable_query_field(f)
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
                    let partition_by = Self::resolve_partition_columns_against_schema(
                        partition_by,
                        input.schema().inner().as_ref(),
                        self.config.case_sensitive,
                    )?;
                    sink_info.partition_by = partition_by.clone();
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
                                        && !k.eq_ignore_ascii_case("partitionOverwriteMode")
                                        && !k.eq_ignore_ascii_case("partition_overwrite_mode")
                                        && !(is_iceberg
                                            && (k
                                                .to_ascii_lowercase()
                                                .starts_with("snapshot-property.")
                                                || k.eq_ignore_ascii_case("delete-granularity")
                                                || k.eq_ignore_ascii_case("delete_granularity")
                                                || k.eq_ignore_ascii_case("deleteGranularity")
                                                || k.eq_ignore_ascii_case(
                                                    "target-delete-file-size-bytes",
                                                )
                                                || k.eq_ignore_ascii_case(
                                                    "target_delete_file_size_bytes",
                                                )
                                                || k.eq_ignore_ascii_case(
                                                    "targetDeleteFileSizeBytes",
                                                )))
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
                    let sort_by = self.resolve_catalog_table_sort(sort_by)?;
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
                        location: Some(table_location),
                        format: write_format.clone(),
                        partition_by,
                        sort_by,
                        bucket_by,
                        cluster_by: cluster_by.clone(),
                        mode: create_mode,
                        properties,
                        is_external: table_is_external || write_options_had_location,
                        is_write_precondition: true,
                    };
                    if let Some(data_source) = data_source.as_ref() {
                        data_source.validate_write_options(
                            &self.ctx.state(),
                            &sink_info.options,
                            is_replace,
                        )?;
                    }
                    let mut in_place_delta_replace = false;
                    if uses_delta_in_place_replace && let Some(existing) = resolved_info.as_ref() {
                        let mut replace_definition = create_options.clone();
                        if let Some(requested) = &requested_location {
                            replace_definition.location = Some(requested.clone());
                        }
                        if let Some(plan) = manager
                            .prepare_delta_in_place_replace(
                                &catalog_table,
                                DeltaInPlaceReplaceRequest {
                                    catalog_table: catalog_table.clone(),
                                    options: replace_definition,
                                    existing: Some(ExistingDeltaReplaceTarget {
                                        status: Box::new(existing.status.clone()),
                                        execution: Box::new(existing.execution.clone()),
                                    }),
                                },
                            )
                            .await?
                        {
                            sink_info.options.push(OptionLayer::OptionList {
                                items: vec![("path".to_string(), plan.location)],
                            });
                            sink_info.lakehouse_table = Some(plan.execution);
                            table_definition_replace = Some(TableDefinitionReplace {
                                columns: create_options
                                    .columns
                                    .iter()
                                    .map(LakeSourceCreateTableColumn::from)
                                    .collect(),
                                comment: create_options.comment.clone(),
                                properties: replace_table_properties.clone().unwrap_or_default(),
                                partition_by: create_options.partition_by.clone(),
                                replace_metadata: replace_table_metadata,
                                existing_catalog_schema: plan.existing_catalog_schema,
                            });
                            in_place_delta_replace = true;
                        }
                    }
                    if !in_place_delta_replace && stage_delta_replace {
                        let mut stage_options = create_options.clone();
                        if let Some(requested) = &requested_location {
                            stage_options.location = Some(requested.clone());
                        } else if !stage_options.is_external
                            && let Some(existing_location) =
                                info.as_ref().and_then(|x| x.location.as_ref())
                        {
                            stage_options.location = Some(existing_location.clone());
                        }
                        let Some(mut staged) = manager
                            .stage_table_replacement(&catalog_table, stage_options)
                            .await?
                        else {
                            return Err(CatalogError::UnsupportedCapability(
                                "atomic Delta table replacement".to_string(),
                            )
                            .into());
                        };
                        let cleanup =
                            sail_catalog::storage_credentials::install_replacement_storage_credentials(
                                self.ctx,
                                &catalog_table,
                                &mut staged,
                            )
                            .await?;
                        access_cleanups.extend(cleanup);
                        let replacement = staged.replacement;
                        if let Some(execution) = replacement.authority.execution() {
                            let mut execution = execution.clone();
                            execution.location_reservation = location_reservation.clone();
                            sink_info.lakehouse_table = Some(execution);
                        } else if location_reservation.is_some() {
                            let create_plan = manager
                                .plan_lakehouse_create(
                                    &catalog_table,
                                    LakehouseCreateRequest {
                                        catalog_table: catalog_table.clone(),
                                        options: create_options.clone(),
                                    },
                                )
                                .await?;
                            let mut execution = create_plan
                                .table
                                .execution
                                .for_operation(LakehouseOperation::Write);
                            execution.location_reservation = location_reservation.clone();
                            sink_info.lakehouse_table = Some(execution);
                        }
                        sink_info.options.push(OptionLayer::OptionList {
                            items: vec![("path".to_string(), replacement.location.clone())],
                        });
                        if !is_table_replace {
                            // Staged V1 writes use ReplaceTable, so the ordinary Overwrite
                            // fallback below does not supply the session partition mode.
                            if self.config.dynamic_partition_overwrite
                                && Self::find_last_write_option(
                                    &sink_info.options,
                                    &["partitionOverwriteMode", "partition_overwrite_mode"],
                                )
                                .is_none()
                            {
                                sink_info.options.push(OptionLayer::OptionList {
                                    items: vec![(
                                        "partitionOverwriteMode".to_string(),
                                        "dynamic".to_string(),
                                    )],
                                });
                            }
                            input = self
                                .rewrite_data_source_delta_table_features(
                                    input,
                                    &write_format,
                                    &mut mode,
                                    &mut sink_info,
                                    state,
                                )
                                .await?;
                        }
                        table_replacement = Some(replacement);
                    } else if !in_place_delta_replace {
                        if uses_delta_in_place_replace
                            && let Some(location) = info.as_ref().and_then(|x| x.location.as_ref())
                            && let Some(requested) = requested_location.as_deref()
                            && !same_write_location(&write_format, requested, location)?
                        {
                            return Err(PlanError::unsupported(
                                "relocating an existing table during replacement",
                            ));
                        }
                        let create_plan = match manager
                            .plan_lakehouse_create(
                                &catalog_table,
                                LakehouseCreateRequest {
                                    catalog_table: catalog_table.clone(),
                                    options: create_options.clone(),
                                },
                            )
                            .await
                        {
                            Ok(plan) => Some(plan),
                            Err(err @ CatalogError::AlreadyExists(_, _)) => {
                                match self
                                    .handle_concurrent_already_exists(
                                        err,
                                        ConcurrentCreateContext {
                                            manager: &manager,
                                            catalog_table: &catalog_table,
                                            table: &table,
                                            mode: &mut mode,
                                            allow_lake_relation,
                                            column_match: column_match.clone(),
                                            has_table_properties,
                                            original_sink_options: original_sink_options.take(),
                                            original_write_format: original_write_format.take(),
                                            input,
                                            access_cleanups: &mut access_cleanups,
                                        },
                                        &mut sink_info,
                                        &mut write_format,
                                        state,
                                    )
                                    .await?
                                {
                                    ConcurrentAlreadyExistsOutcome::Ignore(plan) => {
                                        return Ok(plan);
                                    }
                                    ConcurrentAlreadyExistsOutcome::Append {
                                        plan,
                                        catalog_table,
                                    } => {
                                        input = plan;
                                        is_existing_catalog_table = true;
                                        target_catalog_table =
                                            catalog_table.or(target_catalog_table);
                                        None
                                    }
                                }
                            }
                            Err(e) => return Err(e.into()),
                        };
                        if let Some(mut create_plan) = create_plan {
                            if let Some(location) = create_plan.table.status.location.clone()
                                && create_options.location.as_deref() != Some(location.as_str())
                            {
                                create_options.location = Some(location.clone());
                                sink_info.options.push(OptionLayer::OptionList {
                                    items: vec![("path".to_string(), location)],
                                });
                            }
                            let cleanup =
                                sail_catalog::storage_credentials::install_create_plan_storage_credentials(
                                    self.ctx,
                                    &catalog_table,
                                    &mut create_plan,
                                )
                                .await?;
                            access_cleanups.extend(cleanup);
                            // The catalog may stage the table and require properties for it.
                            if let Some(staged) = &create_plan.staged {
                                create_options.properties = staged.properties.clone();
                            }
                            let mut execution = create_plan
                                .table
                                .execution
                                .for_operation(LakehouseOperation::Write);
                            execution.location_reservation = location_reservation.clone();
                            sink_info.lakehouse_table = Some(execution);
                            let is_iceberg_rest =
                                sink_info.lakehouse_table.as_ref().is_some_and(|binding| {
                                    matches!(
                                        binding.commit,
                                        sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit
                                    )
                                });
                            // Glue can publish the initial snapshot and its WAP target in one create.
                            // REST staging currently supports only the default write target.
                            let supports_catalog_managed_ctas =
                                sink_info.lakehouse_table.as_ref().is_some_and(|binding| {
                                    manager
                                        .catalog_capabilities(&binding.catalog_provider_id.0)
                                        .ok()
                                        .is_some_and(|capabilities| {
                                            if is_iceberg_rest {
                                                manager
                                                    .catalog_vended_credentials_enabled(
                                                        &binding.catalog_provider_id.0,
                                                    )
                                                    .unwrap_or(false)
                                                    && capabilities.contains(
                                                        &LakehouseCapability::CredentialVending,
                                                    )
                                                    && capabilities.contains(
                                                        &LakehouseCapability::CatalogManagedCreate,
                                                    )
                                            } else {
                                                capabilities.contains(
                                                    &LakehouseCapability::CatalogManagedCreate,
                                                )
                                            }
                                        })
                                });
                            let supports_staged_ctas = if !is_replace
                                && supports_catalog_managed_ctas
                                && is_iceberg
                                && is_iceberg_rest
                            {
                                match data_source
                                    .as_ref()
                                    .cloned()
                                    .and_then(|ds| ds.as_lake_source())
                                {
                                    Some(lake_source) => lake_source.supports_staged_ctas(
                                        &self.ctx.state(),
                                        &sink_info.options,
                                    )?,
                                    None => false,
                                }
                            } else {
                                false
                            };
                            let stage_iceberg_write = is_iceberg
                                && (is_replace
                                    || (supports_catalog_managed_ctas
                                        && create_options.bucket_by.is_none()
                                        && (!is_iceberg_rest || supports_staged_ctas)
                                        && matches!(
                                            mode,
                                            WriteMode::ErrorIfExists
                                                | WriteMode::IgnoreIfExists
                                                | WriteMode::Append {
                                                    error_if_absent: false
                                                }
                                        )));
                            let mut existing_append = false;
                            if stage_iceberg_write {
                                let mut stage_options = create_options.clone();
                                if !is_replace {
                                    stage_options.mode = if !is_iceberg_rest
                                        && matches!(mode, WriteMode::IgnoreIfExists)
                                    {
                                        CreateTableMode::CreateIfNotExists
                                    } else {
                                        CreateTableMode::Create
                                    };
                                }
                                if info.is_none() && !write_options_had_location && is_iceberg_rest
                                {
                                    stage_options.location = None;
                                }
                                let staged = match manager
                                    .stage_table_replacement(&catalog_table, stage_options)
                                    .await
                                {
                                    Ok(Some(staged)) => Some(staged),
                                    Ok(None)
                                        if !is_replace
                                            || (is_iceberg_rest
                                                && info.is_none()
                                                && create_mode
                                                    == CreateTableMode::CreateOrReplace) =>
                                    {
                                        None
                                    }
                                    Ok(None) => {
                                        return Err(CatalogError::UnsupportedCapability(
                                            "atomic Iceberg table replacement".to_string(),
                                        )
                                        .into());
                                    }
                                    Err(err @ CatalogError::AlreadyExists(_, _)) => {
                                        match self
                                            .handle_concurrent_already_exists(
                                                err,
                                                ConcurrentCreateContext {
                                                    manager: &manager,
                                                    catalog_table: &catalog_table,
                                                    table: &table,
                                                    mode: &mut mode,
                                                    allow_lake_relation,
                                                    column_match: column_match.clone(),
                                                    has_table_properties,
                                                    original_sink_options: original_sink_options
                                                        .take(),
                                                    original_write_format: original_write_format
                                                        .take(),
                                                    input,
                                                    access_cleanups: &mut access_cleanups,
                                                },
                                                &mut sink_info,
                                                &mut write_format,
                                                state,
                                            )
                                            .await?
                                        {
                                            ConcurrentAlreadyExistsOutcome::Ignore(plan) => {
                                                return Ok(plan);
                                            }
                                            ConcurrentAlreadyExistsOutcome::Append {
                                                plan,
                                                catalog_table,
                                            } => {
                                                input = plan;
                                                existing_append = true;
                                                is_existing_catalog_table = true;
                                                target_catalog_table =
                                                    catalog_table.or(target_catalog_table);
                                                None
                                            }
                                        }
                                    }
                                    Err(CatalogError::UnsupportedCapability(_)) if !is_replace => {
                                        None
                                    }
                                    Err(e) => return Err(e.into()),
                                };
                                if let Some(mut staged) = staged {
                                    let cleanup =
                                        sail_catalog::storage_credentials::install_replacement_storage_credentials(
                                            self.ctx,
                                            &catalog_table,
                                            &mut staged,
                                        )
                                        .await?;
                                    access_cleanups.extend(cleanup);
                                    let replacement = staged.replacement;
                                    if let Some(execution) = replacement.authority.execution() {
                                        sink_info.lakehouse_table = Some(execution.clone());
                                    }
                                    sink_info.options.push(OptionLayer::OptionList {
                                        items: vec![(
                                            "path".to_string(),
                                            replacement.location.clone(),
                                        )],
                                    });
                                    table_replacement = Some(replacement);
                                }
                            }
                            if !existing_append
                                && table_replacement.is_none()
                                && let Some(staged) = create_plan.staged.as_deref()
                            {
                                // The first commit of the write creates the table that the catalog
                                // staged, and the catalog registers the table after the commit, so
                                // a write that fails leaves no table in the catalog.
                                sink_info.lakehouse_table = Some(
                                    create_plan
                                        .table
                                        .execution
                                        .for_operation(LakehouseOperation::Create),
                                );
                                staged_create = Some(staged_lake_source_create_table_info(
                                    &create_options,
                                    is_table_replace,
                                    create_plan.table.execution.clone(),
                                    staged,
                                )?);
                            } else if !existing_append && table_replacement.is_none() {
                                let defer_file_table = registered_file_create
                                    // A new S3 table may need to exist before the catalog
                                    // can issue the credentials used to write its files.
                                    && (create_mode.is_replace()
                                        || !manager.catalog_vended_credentials_enabled(
                                            &create_plan.table.execution.catalog_provider_id.0,
                                        )?
                                        || create_options.location.as_ref().is_some_and(|path| {
                                            resolve_catalog_writer_url(path.clone())
                                                .is_ok_and(|url| canonical_storage_scheme(url.scheme()) != "s3")
                                        }));
                                if defer_file_table {
                                    is_existing_catalog_table = resolved_info.is_some();
                                    // IF NOT EXISTS applies to the catalog name, not the directory.
                                    // A concurrent creator must not inherit this write's partitions.
                                    if matches!(mode, WriteMode::IgnoreIfExists) {
                                        mode = WriteMode::ErrorIfExists;
                                        create_options.mode = CreateTableMode::Create;
                                    }
                                    if let Some(reservation) = location_reservation.take() {
                                        access_cleanups.push(TableAccessCleanup::new(move || {
                                            drop(reservation)
                                        }));
                                    }
                                    deferred_create_table_json = Some(
                                        serde_json::to_string(&create_options).map_err(|e| {
                                            PlanError::internal(format!(
                                                "failed to serialize table creation options: {e}"
                                            ))
                                        })?,
                                    );
                                } else {
                                    if let Some(properties) = replace_table_properties {
                                        table_definition_replace = Some(TableDefinitionReplace {
                                            columns: create_options
                                                .columns
                                                .iter()
                                                .map(LakeSourceCreateTableColumn::from)
                                                .collect(),
                                            comment: create_options.comment.clone(),
                                            properties,
                                            partition_by: create_options.partition_by.clone(),
                                            replace_metadata: true,
                                            existing_catalog_schema: None,
                                        });
                                    }
                                    // A retried Delta overwrite may be a no-op. In that case
                                    // preserve the existing catalog entry as well as the data.
                                    skip_preconditions_on_empty_exec = info.is_some()
                                        && write_format.eq_ignore_ascii_case("delta")
                                        && is_replace;
                                    if is_iceberg
                                        && info.is_none()
                                        && create_options.mode == CreateTableMode::CreateOrReplace
                                    {
                                        create_options.mode = CreateTableMode::Create;
                                        table_definition_replace = None;
                                        mode = WriteMode::ErrorIfExists;
                                    }
                                    if info.is_none()
                                        && let Some(execution) = sink_info.lakehouse_table.as_mut()
                                    {
                                        execution.operation = LakehouseOperation::Create;
                                    }
                                    let command = CatalogCommand::CreateTable {
                                        table: catalog_table,
                                        options: create_options,
                                    };
                                    preconditions.push(Arc::new(
                                        self.resolve_catalog_command_with_reservation(
                                            command,
                                            location_reservation.take(),
                                        )?,
                                    ));
                                }
                            }
                        }
                    }
                }

                if sink_info.lakehouse_table.is_none() {
                    sink_info.lakehouse_table = info
                        .as_ref()
                        .and_then(|info| info.lakehouse_table.as_ref())
                        .map(|context| context.for_operation(LakehouseOperation::Write));
                }
                if use_existing && existing_table_columns.is_none() && !v1_delta_overwrite_schema {
                    existing_table_columns = info.as_ref().map(|info| info.columns.clone());
                }

                sink_info.mode = if let Some(replacement) = table_replacement {
                    SinkMode::ReplaceTable {
                        replacement: Box::new(replacement),
                        replace_metadata: is_table_replace,
                        case_sensitive: self.config.case_sensitive,
                        mode: match mode {
                            WriteMode::Append { .. } => spec::SaveMode::Append,
                            WriteMode::ErrorIfExists => spec::SaveMode::ErrorIfExists,
                            WriteMode::IgnoreIfExists => spec::SaveMode::IgnoreIfExists,
                            _ => spec::SaveMode::Overwrite,
                        },
                    }
                } else if let Some(info) = staged_create {
                    SinkMode::CreateStagedTable {
                        info: Box::new(info),
                        ignore_if_exists: matches!(mode, WriteMode::IgnoreIfExists),
                    }
                } else if let Some(replacement) = table_definition_replace {
                    SinkMode::ReplaceTableDefinition(Box::new(replacement))
                } else if let Some(predicate) = partition_predicate {
                    SinkMode::OverwriteIf {
                        condition: Box::new(ExprWithSource::new(predicate, None)),
                    }
                } else {
                    self.resolve_write_mode(
                        mode,
                        schema_for_cond.as_ref(),
                        &write_format,
                        &sink_info.options,
                        &mut input,
                        state,
                    )
                    .await?
                };
            }
        };
        if by_name
            && let SinkMode::OverwriteUsing {
                columns,
                source_keys,
                ..
            } = &mut sink_info.mode
        {
            self.capture_replace_using_source_keys(
                columns,
                source_keys,
                &input_schema,
                input.schema(),
            )?;
        }
        input = self
            .rewrite_delta_check_constraints_from_options(
                input,
                &write_format,
                &sink_info,
                existing_table_columns.as_deref(),
                state,
            )
            .await?;
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        // Spark resolves the static SQL spec in the session time zone. The writer can
        // independently choose a different zone for the files it emits.
        let mut static_partition_filter = Vec::with_capacity(listing_static_values.len());
        for part in listing_static_values {
            let formatted = if let Some((field, value)) = part {
                let value = format_partition_scalar_value(
                    &field,
                    &value,
                    Some(&self.config.session_timezone),
                    self.config.ansi_mode,
                )?;
                if static_overwrite {
                    sink_info
                        .overwrite_static_partition
                        .push((field.name().clone(), value.clone()));
                }
                Some(value)
            } else {
                None
            };
            static_partition_filter.push(formatted);
        }
        if !write_format.eq_ignore_ascii_case("delta") {
            match sink_info.mode {
                SinkMode::OverwriteUsing { .. } => {
                    return Err(PlanError::unsupported(
                        "REPLACE USING requires a Delta table",
                    ));
                }
                SinkMode::OverwriteOn { .. } => {
                    return Err(PlanError::unsupported("REPLACE ON requires a Delta table"));
                }
                _ => {}
            }
        }
        if write_format.eq_ignore_ascii_case("delta")
            && !matches!(
                sink_info.mode,
                SinkMode::OverwriteUsing { .. } | SinkMode::OverwriteOn { .. }
            )
            && (find_write_option(&sink_info.options, "replaceUsing").is_some()
                || find_write_option(&sink_info.options, "replaceOn").is_some())
        {
            if matches!(sink_info.mode, SinkMode::OverwriteIf { .. }) {
                return Err(PlanError::invalid(
                    "[DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine overwrite by filter and replaceUsing or replaceOn",
                ));
            }
            if matches!(sink_info.mode, SinkMode::OverwritePartitions) {
                return Err(PlanError::invalid(
                    "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine dynamic partition overwrite and replaceUsing or replaceOn",
                ));
            }
            if matches!(
                sink_info.mode,
                SinkMode::IgnoreIfExists
                    | SinkMode::ErrorIfExists
                    | SinkMode::CreateStagedTable { .. }
            ) {
                let _ = super::write_v1::parse_replace_using_column_names(&sink_info.options)?;
            } else {
                let _ = super::write_v1::parse_replace_matching_option_layers(
                    &sink_info.options,
                    false,
                )?;
            }
        }
        let data_source = registry.get_data_source(&write_format)?;
        if data_source.supports_registered_partitions() {
            let explicit_overwrite_mode = Self::take_listing_partition_overwrite_mode(
                &mut sink_info.options,
                is_data_source_target,
                is_data_source_target || is_overwrite_candidate,
            )?;
            let dynamic_overwrite =
                explicit_overwrite_mode.unwrap_or(self.config.dynamic_partition_overwrite);
            if is_overwrite_candidate
                && matches!(sink_info.mode, SinkMode::Overwrite)
                && !sink_info.partition_by.is_empty()
                && dynamic_overwrite
                && sink_info.overwrite_static_partition.len() < sink_info.partition_by.len()
            {
                sink_info.mode = SinkMode::OverwritePartitions;
                sink_info.overwrite_static_partition.clear();
            }
        } else if use_session_overwrite_mode && matches!(sink_info.mode, SinkMode::Overwrite) {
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
        if sink_info.cluster_by.is_some() && !write_format.eq_ignore_ascii_case("delta") {
            return Err(PlanError::unsupported(
                "CLUSTER BY is only supported for Delta Lake tables",
            ));
        }
        sink_info.input = input;
        sink_info.snapshot_pins = state.existing_lake_snapshot_pins();
        if let Some(catalog_table) = target_catalog_table
            && data_source.supports_registered_partitions()
            && (!sink_info.partition_by.is_empty()
                || deferred_create_table_json.is_some()
                || is_existing_catalog_table)
            && self
                .ctx
                .extension::<CatalogManager>()?
                .tracks_file_partitions(&catalog_table)?
        {
            let partition_columns: Vec<String> = sink_info
                .partition_by
                .iter()
                .map(|field| field.column.clone())
                .collect();
            if static_partition_filter.len() != partition_columns.len() {
                static_partition_filter = vec![None; partition_columns.len()];
            }
            let path = find_path_in_options(&sink_info.options)
                .ok_or_else(|| PlanError::internal("missing path for catalog-tracked table"))?;
            let table_url = resolve_catalog_writer_url(path)?.to_string();
            sink_info.catalog_commit = Some(CatalogFileCommit {
                catalog_table,
                table_url,
                write_format: data_source.name().to_string(),
                write_options: vec![],
                table_options: vec![],
                is_existing_table: is_existing_catalog_table,
                partition_columns,
                static_partition: static_partition_filter,
                replace_table_json: deferred_create_table_json,
                path_glob_filter: None,
            });
        }
        if write_format.eq_ignore_ascii_case("delta")
            && matches!(sink_info.mode, SinkMode::Append)
            && Self::is_delta_layout_write(&sink_info.options)
            && let Some((_, sql)) =
                Self::find_last_write_option(&sink_info.options, &["replaceWhere", "replace_where"])
        {
            let alias = find_write_option(&sink_info.options, "targetAlias");
            sink_info.delta_append_predicate = Some(self.delta_append_predicate(sql, alias));
        }
        let plan = data_source
            .create_writer(&self.ctx.state(), sink_info)
            .await?;
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(
                BarrierNode::new(preconditions, Arc::new(plan))
                    .with_skip_preconditions_on_empty_exec(skip_preconditions_on_empty_exec),
            ),
        });
        Ok(AccessCleanupNode::wrap(plan, access_cleanups.take()))
    }

    async fn handle_concurrent_already_exists(
        &self,
        err: CatalogError,
        context: ConcurrentCreateContext<'_>,
        sink_info: &mut SinkInfo,
        write_format: &mut String,
        state: &mut PlanResolverState,
    ) -> PlanResult<ConcurrentAlreadyExistsOutcome> {
        let ConcurrentCreateContext {
            manager,
            catalog_table,
            table,
            mode,
            allow_lake_relation,
            column_match,
            has_table_properties,
            original_sink_options,
            original_write_format,
            input,
            access_cleanups,
        } = context;
        match mode {
            WriteMode::IgnoreIfExists => match manager.get_table(catalog_table).await {
                Ok(_) => {
                    access_cleanups.run_now();
                    Ok(ConcurrentAlreadyExistsOutcome::Ignore(
                        LogicalPlanBuilder::empty(false).build()?,
                    ))
                }
                Err(CatalogError::NotFound(_, _)) => Err(err.into()),
                Err(e) => Err(e.into()),
            },
            WriteMode::Append {
                error_if_absent: false,
            } => {
                access_cleanups.run_now();
                let Some(existing) = self
                    .resolve_table_info_with_relation(
                        table,
                        allow_lake_relation,
                        LakehouseOperation::Write,
                        state,
                    )
                    .await?
                else {
                    return Err(err.into());
                };
                if let Some(options) = original_sink_options {
                    sink_info.options = options;
                }
                if let Some(format) = original_write_format {
                    *write_format = format;
                }
                sink_info.lakehouse_table = None;
                let catalog_table = existing.info.catalog_table.clone();
                let plan = self
                    .apply_existing_table_write(
                        input,
                        ExistingTableWrite {
                            existing: &existing.info,
                            table,
                            mode,
                            column_match,
                            has_table_properties,
                        },
                        sink_info,
                        write_format,
                        state,
                    )
                    .await?;
                Ok(ConcurrentAlreadyExistsOutcome::Append {
                    plan,
                    catalog_table,
                })
            }
            _ => Err(err.into()),
        }
    }

    async fn apply_existing_table_write(
        &self,
        mut input: LogicalPlan,
        write: ExistingTableWrite<'_>,
        sink_info: &mut SinkInfo,
        write_format: &mut String,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let ExistingTableWrite {
            existing,
            table,
            mode,
            column_match,
            has_table_properties,
        } = write;
        if has_table_properties {
            return Err(PlanError::invalid(
                "cannot specify table properties when writing to an existing table",
            ));
        }
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        existing.validate_write_info(
            write_format,
            sink_info,
            &registry,
            self.config.case_sensitive,
        )?;
        if mode.is_replace_matching()
            && let Some(requested) = find_write_option(&sink_info.options, "path")
            && let Some(location) = existing.location.as_deref()
            && !same_write_location("delta", requested, location)?
        {
            return Err(PlanError::unsupported(
                "relocating an existing table during replacement",
            ));
        }
        let is_delta = existing.format.eq_ignore_ascii_case("delta");
        let is_iceberg = existing.format.eq_ignore_ascii_case("iceberg");
        let (delta_merge_schema, delta_overwrite_schema) = if is_delta {
            Self::delta_schema_options(&sink_info.options, mode)?
        } else {
            (false, false)
        };
        if is_delta && Self::is_delta_layout_write(&sink_info.options) && !delta_overwrite_schema {
            input = Self::align_delta_columns(
                input,
                &existing.schema(),
                &column_match,
                super::delta::DeltaColumnAlignment::Layout,
            )?;
        }
        self.validate_replace_matching(
            mode,
            &input,
            &column_match,
            existing,
            sink_info.sql_insert,
            delta_merge_schema,
        )?;
        input = self
            .resolve_replace_on(mode, input, &column_match, existing, state)
            .await?;
        input = self.align_replace_matching_columns(
            input,
            mode,
            &column_match,
            existing,
            sink_info.sql_insert,
            delta_merge_schema,
        )?;
        if delta_overwrite_schema
            && !matches!(
                mode,
                WriteMode::Replace { .. } | WriteMode::Truncate | WriteMode::TruncatePartitions
            )
        {
            return Err(PlanError::invalid(
                "overwriteSchema option can only be used with overwrite save mode",
            ));
        }
        let iceberg_merge_schema = is_iceberg
            && Self::resolve_boolean_write_option(
                &sink_info.options,
                &["mergeSchema", "merge_schema", "merge-schema"],
            )?
            .unwrap_or(false);
        let lake_source_merge_schema = delta_merge_schema || iceberg_merge_schema;
        let conditional_delta_by_name = is_delta
            && matches!(
                mode,
                WriteMode::TruncateIf { .. }
                    | WriteMode::ReplaceUsing { .. }
                    | WriteMode::ReplaceOn(_)
            )
            && matches!(&column_match, WriteColumnMatch::ByName);
        let evolve_replace = delta_merge_schema
            && mode.is_replace_matching()
            && (matches!(&column_match, WriteColumnMatch::ByPosition)
                || existing.has_column_expressions());
        if !lake_source_merge_schema || evolve_replace {
            let evolved;
            let existing = if evolve_replace {
                evolved = self.extend_replace_matching_schema(
                    existing,
                    input.schema(),
                    &column_match,
                    delta_merge_schema,
                )?;
                &evolved
            } else {
                existing
            };
            sink_info
                .identity_columns_to_track
                .extend(Self::omitted_identity_columns(
                    &input,
                    &column_match,
                    existing,
                )?);
            if conditional_delta_by_name {
                // Name alignment can fill omitted columns, but must not discard
                // unknown columns before Delta validates a conditional overwrite.
                for field in input.schema().fields() {
                    if !existing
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
                && input.schema().fields().len() < existing.columns.len()
            {
                // Conditional Delta writes complete omitted columns by name even
                // when the target has no column expressions or NOT NULL constraints.
                self.rewrite_write_input_with_column_expressions(
                    input,
                    column_match,
                    existing,
                    state,
                )
                .await?
            } else {
                self.rewrite_write_input(input, column_match, existing, state)
                    .await?
            };
        } else if conditional_delta_by_name
            && Self::can_rewrite_without_schema_changes(input.schema(), existing)
        {
            // Normalize compatible inputs, including full-width generated values.
            // Do not discard new fields or coerce supplied types before Delta
            // validates schema evolution.
            sink_info
                .identity_columns_to_track
                .extend(Self::omitted_identity_columns(
                    &input,
                    &column_match,
                    existing,
                )?);
            input = self
                .rewrite_write_input_with_column_expressions(input, column_match, existing, state)
                .await?;
        }
        input = self
            .apply_delta_table_constraints(input, existing, state)
            .await?;
        apply_existing_table_to_sink(existing, table, sink_info, write_format)?;
        sink_info.lakehouse_table = existing
            .lakehouse_table
            .as_ref()
            .map(|context| context.for_operation(LakehouseOperation::Write));
        Ok(input)
    }

    pub(super) fn resolve_write_cluster_by_columns(
        &self,
        cluster_by: Vec<spec::Identifier>,
    ) -> PlanResult<Option<Vec<spec::ObjectName>>> {
        if cluster_by.is_empty() {
            Ok(None)
        } else {
            let names = cluster_by
                .into_iter()
                .map(|ident| {
                    let raw: String = ident.into();
                    let ast = sail_sql_analyzer::parser::parse_object_name(&raw)?;
                    Ok(sail_sql_analyzer::expression::from_ast_object_name(ast)?)
                })
                .collect::<PlanResult<Vec<_>>>()?;
            Ok(Some(names))
        }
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

    /// Resolves the write mode against an optional table schema.
    /// If the table schema is not specified, conditional overwrite is not allowed.
    async fn resolve_write_mode(
        &self,
        mode: WriteMode,
        schema: Option<&Schema>,
        format: &str,
        options: &[OptionLayer],
        input: &mut LogicalPlan,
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
                let mut schema = DFSchema::try_from(schema)?;
                // Resolve replaceWhere against the target alias, then use bare column
                // names for the writer's constraint and partition filters.
                if format.eq_ignore_ascii_case("delta")
                    && condition.source.is_some()
                    && let Some(alias) = find_write_option(options, "targetAlias")
                {
                    schema = schema.replace_qualifier(TableReference::bare(alias));
                }
                let schema = Arc::new(schema);
                let expr = self
                    .resolve_expression(condition.expr, &schema, state)
                    .await?;
                self.validate_row_level_condition("OVERWRITE", &expr)?;
                // Delta uses the predicate for both incoming checks and existing rows.
                // Apply the session's coercions once before those branches are built.
                let expr = if format.eq_ignore_ascii_case("delta") {
                    let plan = LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(
                        datafusion_expr::EmptyRelation {
                            produce_one_row: false,
                            schema,
                        },
                    ))
                    .filter(expr)?
                    .build()?;
                    let session = self.ctx.state();
                    let analyzed = session.analyzer().execute_and_check(
                        plan,
                        session.config_options().as_ref(),
                        |_, _| {},
                    )?;
                    let LogicalPlan::Filter(filter) = analyzed else {
                        return Err(PlanError::internal("expected Delta overwrite filter"));
                    };
                    filter.predicate
                } else {
                    expr
                };
                let expr = unnormalize_col(expr);
                let expr = self.rewrite_expression_for_external_schema(expr, state)?;
                Ok(SinkMode::OverwriteIf {
                    condition: Box::new(ExprWithSource::new(expr, condition.source)),
                })
            }
            WriteMode::ReplaceOn(ReplaceOn::Resolved {
                condition,
                source,
                originals,
            }) => {
                if !originals.is_empty() {
                    *input =
                        super::replace_on::preserve_replace_on_columns(input, &source, &originals)?;
                }
                Ok(SinkMode::OverwriteOn {
                    condition,
                    case_sensitive: self.config.case_sensitive,
                    predicate_columns: originals.len(),
                })
            }
            WriteMode::ReplaceOn(ReplaceOn::Unresolved { .. }) => Err(PlanError::analysis(
                "REPLACE ON requires an existing Delta table",
            )),
            WriteMode::ReplaceUsing {
                columns,
                source_keys,
            } => Ok(SinkMode::OverwriteUsing {
                columns,
                case_sensitive: self.config.case_sensitive,
                source_keys,
            }),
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
        Ok(self
            .resolve_table_info_with_relation(table, false, LakehouseOperation::Read, state)
            .await?
            .map(|resolved| resolved.info))
    }

    async fn populate_v1_delta_table_definition_replace(
        &self,
        manager: &CatalogManager,
        catalog_table: &[String],
        resolved: &ResolvedTableInfo,
        schema: &Schema,
        requested_location: Option<&str>,
        sink_info: &mut SinkInfo,
        table_definition_replace: &mut Option<TableDefinitionReplace>,
    ) -> PlanResult<()> {
        let (existing_comment, existing_is_external) = match &resolved.status.kind {
            TableKind::Table {
                comment,
                is_external,
                ..
            } => (comment.clone(), *is_external),
            _ => (None, false),
        };
        let columns: Vec<CreateTableColumnOptions> = schema
            .fields()
            .iter()
            .map(|f| nullable_query_field(f))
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
        let option_properties: Vec<(String, String)> = sink_info
            .options
            .iter()
            .flat_map(|layer| match layer {
                OptionLayer::OptionList { items } => items
                    .iter()
                    .filter_map(|(k, v)| {
                        if !k.eq_ignore_ascii_case("path")
                            && !k.eq_ignore_ascii_case("location")
                            && !k.eq_ignore_ascii_case("partitionOverwriteMode")
                            && !k.eq_ignore_ascii_case("partition_overwrite_mode")
                        {
                            Some((format!("option.{k}"), v.clone()))
                        } else {
                            None
                        }
                    })
                    .collect(),
                _ => vec![],
            })
            .collect();
        let replace_definition = CreateTableOptions {
            columns: columns.clone(),
            comment: existing_comment.clone(),
            constraints: vec![],
            location: requested_location
                .map(str::to_string)
                .or_else(|| resolved.info.location.clone()),
            format: "delta".to_string(),
            partition_by: sink_info.partition_by.clone(),
            sort_by: resolved.info.sort_by.clone(),
            bucket_by: resolved.info.bucket_by.clone(),
            cluster_by: sink_info.cluster_by.clone(),
            mode: CreateTableMode::CreateOrReplace,
            properties: option_properties,
            is_external: existing_is_external,
            is_write_precondition: true,
        };
        if let Some(plan) = manager
            .prepare_delta_in_place_replace(
                catalog_table,
                DeltaInPlaceReplaceRequest {
                    catalog_table: catalog_table.to_vec(),
                    options: replace_definition,
                    existing: Some(ExistingDeltaReplaceTarget {
                        status: Box::new(resolved.status.clone()),
                        execution: Box::new(resolved.execution.clone()),
                    }),
                },
            )
            .await?
        {
            sink_info.options.push(OptionLayer::OptionList {
                items: vec![("path".to_string(), plan.location)],
            });
            sink_info.lakehouse_table = Some(plan.execution);
            *table_definition_replace = Some(TableDefinitionReplace {
                columns: columns
                    .iter()
                    .map(LakeSourceCreateTableColumn::from)
                    .collect(),
                comment: existing_comment,
                properties: vec![],
                partition_by: sink_info.partition_by.clone(),
                replace_metadata: false,
                existing_catalog_schema: plan.existing_catalog_schema,
            });
        }
        Ok(())
    }

    async fn resolve_table_info_with_relation(
        &self,
        table: &spec::ObjectName,
        allow_lake_relation: bool,
        operation: LakehouseOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<ResolvedTableInfo>> {
        let catalog_table: Vec<String> = table.clone().into();
        let manager = self.ctx.extension::<CatalogManager>()?;
        // The table shares the catalog lookup of the reads in the query, so that the query
        // writes to the table metadata that it reads.
        let lookup = Self::lookup_catalog_table(&manager, &catalog_table, state).await;
        let (lookup, write_options) = match lookup {
            Ok(x) => (x, Vec::new()),
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::InvalidNamespace(_)) => {
                let fallback_miss = |error: CatalogError| -> PlanResult<Option<ResolvedTableInfo>> {
                    if matches!(error, CatalogError::NotFound(_, _)) {
                        Ok(None)
                    } else {
                        Err(error.into())
                    }
                };
                if !allow_lake_relation {
                    return fallback_miss(error);
                }
                let Some((candidate_name, base_reference)) = catalog_table.split_last() else {
                    return fallback_miss(error);
                };
                if base_reference.is_empty() {
                    return fallback_miss(error);
                }
                let base_lookup =
                    match Self::lookup_catalog_table(&manager, base_reference, state).await {
                        Ok(lookup) => lookup,
                        Err(
                            CatalogError::NotFound(_, _)
                            | CatalogError::NotSupported(_)
                            | CatalogError::InvalidNamespace(_)
                            | CatalogError::InvalidArgument(_),
                        ) => return fallback_miss(error),
                        Err(e) => return Err(e.into()),
                    };
                let TableKind::Table { format, .. } = &base_lookup.0.kind else {
                    return fallback_miss(error);
                };
                let registry = self.ctx.extension::<DataSourceRegistry>()?;
                let Some(lake_source) = registry.get_lake_source_if_supported(format)? else {
                    return fallback_miss(error);
                };
                let Some(relation_provider) = lake_source.relation_provider() else {
                    return fallback_miss(error);
                };
                match relation_provider.resolve_relation(candidate_name) {
                    sail_common_datafusion::lakerelation::LakeRelationResolution::Unrecognized => {
                        return fallback_miss(error);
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
                location,
                format,
                properties,
                ..
            } => {
                let location = location.clone();
                let format = format.clone();
                let properties = properties.clone();
                let initial_columns_empty = columns.is_empty();
                let resolved = resolved.as_ref().ok_or_else(|| {
                    PlanError::internal("catalog table without lakehouse resolution")
                })?;
                let lakehouse_table = self
                    .begin_resolved_table_access(resolved, operation)
                    .await?;
                let write_precondition_lakehouse_table =
                    Some(lakehouse_table.for_operation(LakehouseOperation::WritePrecondition));
                let mut refreshed_status = status.clone();
                let mut default_values = HashMap::new();
                let mut has_committed_storage_metadata = true;

                if initial_columns_empty
                    || format.eq_ignore_ascii_case("iceberg")
                    || format.eq_ignore_ascii_case("delta")
                {
                    let registry = self.ctx.extension::<DataSourceRegistry>().map_err(|e| {
                        PlanError::invalid(format!(
                            "failed to access source registry for table `{table:?}`: {e}",
                        ))
                    })?;
                    let source_info = SourceInfo {
                        paths: location.iter().cloned().collect(),
                        lakehouse_table: write_precondition_lakehouse_table,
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
                    };
                    if let Some(lake_source) = registry
                        .get_lake_source_if_supported(&format)
                        .map_err(PlanError::from)?
                    {
                        if format.eq_ignore_ascii_case("delta") && location.is_none() {
                            has_committed_storage_metadata = false;
                        } else {
                            match lake_source
                                .infer_metadata(&self.ctx.state(), source_info)
                                .await
                            {
                                Ok(metadata) => {
                                    for field in metadata.schema.fields() {
                                        if let Some(value) = ColumnFeatures::from_field(field)
                                            .current_default_value()?
                                        {
                                            default_values.insert(field.name().clone(), value);
                                        }
                                    }
                                    apply_lake_source_metadata_to_table_status(
                                        &mut refreshed_status,
                                        metadata,
                                        format.eq_ignore_ascii_case("delta"),
                                        self.config.case_sensitive,
                                    );
                                }
                                Err(e) if format.eq_ignore_ascii_case("delta") => {
                                    if initial_columns_empty
                                        && !super::row_level::is_missing_lake_path_error(&e)
                                    {
                                        return Err(PlanError::invalid(format!(
                                            "failed to infer metadata for table `{table:?}` from format `{format}`: {e}",
                                        )));
                                    }
                                    has_committed_storage_metadata = false;
                                    log::debug!(
                                        "using catalog metadata for Delta table `{table:?}` because the Delta log metadata could not be loaded yet: {e}"
                                    );
                                }
                                Err(e) => {
                                    return Err(PlanError::invalid(format!(
                                        "failed to infer metadata for table `{table:?}` from format `{format}`: {e}",
                                    )));
                                }
                            }
                        }
                    } else if initial_columns_empty {
                        let data_source = registry.get_data_source(&format).map_err(|e| {
                            PlanError::invalid(format!(
                                "failed to resolve data source `{format}` for table `{table:?}`: {e}",
                            ))
                        })?;
                        let schema = data_source
                            .infer_schema(&self.ctx.state(), source_info)
                            .await
                            .map_err(|e| {
                                PlanError::invalid(format!(
                                    "failed to infer schema for table `{table:?}` from data source `{format}`: {e}",
                                ))
                            })?;
                        if let TableKind::Table { columns, .. } = &mut refreshed_status.kind {
                            *columns = Self::table_columns_from_format_schema(schema.as_ref());
                        }
                    }
                }
                let TableKind::Table {
                    columns,
                    location,
                    format,
                    partition_by,
                    sort_by,
                    bucket_by,
                    properties,
                    ..
                } = refreshed_status.kind
                else {
                    return Err(PlanError::internal(
                        "unexpected table kind after table metadata refresh",
                    ));
                };
                Ok(Some(ResolvedTableInfo {
                    info: TableInfo {
                        catalog_table: Some(resolved.execution.catalog_table.clone()),
                        lakehouse_table: Some(lakehouse_table.clone()),
                        columns,
                        default_values,
                        location,
                        format,
                        partition_by,
                        sort_by,
                        bucket_by,
                        properties,
                        write_options,
                    },
                    status: status.clone(),
                    execution: lakehouse_table,
                    has_committed_storage_metadata,
                }))
            }
            _ => Ok(None),
        }
    }

    pub(super) fn table_columns_from_format_schema(schema: &Schema) -> Vec<TableColumnStatus> {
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

    pub(super) fn omitted_identity_columns(
        input: &LogicalPlan,
        column_match: &WriteColumnMatch,
        info: &TableInfo,
    ) -> PlanResult<Vec<String>> {
        if !info.columns.iter().any(|column| column.identity.is_some()) {
            return Ok(Vec::new());
        }
        let provided = Self::classify_input_to_table_columns(input, column_match, info)?;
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
        let has_column_expressions = info.has_column_expressions();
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
        self.cast_to_column_with_mode(expr, field, schema, false)
    }

    fn cast_to_column_with_mode(
        &self,
        expr: Expr,
        field: &datafusion::arrow::datatypes::Field,
        schema: &DFSchema,
        allow_positional_struct_cast: bool,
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
        let (_, source_field) = expr.to_field(schema)?;
        if fields_have_same_logical_type(source_field.as_ref(), field) {
            return Ok(expr);
        }
        let expr = match (source_field.data_type(), data_type) {
            (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
                session_wall_clock(expr, data_type, &self.config.session_timezone)
            }
            (DataType::Timestamp(_, Some(_)), DataType::Time32(_) | DataType::Time64(_)) => {
                sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ltz_to_time(
                    expr,
                    data_type.clone(),
                    &self.config.session_timezone,
                    false,
                )
            }
            _ => expr,
        };
        let (_, current_field) = expr.to_field(schema)?;
        if allow_positional_struct_cast
            && can_cast_struct_positionally(current_field.data_type(), field.data_type())
            && !can_cast_struct_for_coercion(current_field.data_type(), field.data_type())
        {
            let expected_meta =
                sync_top_level_type_metadata(current_field.metadata(), field.metadata());
            let target = explicit_cast_target_field(
                field.data_type().clone(),
                cast_output_nullable(current_field.as_ref(), field.data_type()),
                expected_meta,
            );
            let casted =
                cast_struct_positionally_to_field(expr, current_field.data_type(), target, false);
            return Ok(truncate_time_expr_if_needed(
                casted,
                Some(current_field.as_ref()),
                field,
            ));
        }
        Ok(coerce_expr_to_target_field(
            expr,
            current_field.as_ref(),
            field,
            schema,
        )?)
    }

    fn delta_write_widening(
        &self,
        info: &TableInfo,
        merge_schema: bool,
    ) -> PlanResult<Option<Arc<dyn LakeSource>>> {
        if merge_schema && info.delta_type_widening_enabled() {
            Ok(Some(
                self.ctx
                    .extension::<DataSourceRegistry>()?
                    .get_lake_source("delta")?,
            ))
        } else {
            Ok(None)
        }
    }

    // Retain new fields while applying positional assignments and enforcing
    // generated, default and identity columns against the existing table.
    pub(super) fn extend_replace_matching_schema(
        &self,
        info: &TableInfo,
        input: &DFSchema,
        column_match: &WriteColumnMatch,
        merge_schema: bool,
    ) -> PlanResult<TableInfo> {
        let mut extended = info.clone();
        let widening = self.delta_write_widening(info, merge_schema)?;
        for (index, field) in input.fields().iter().enumerate() {
            let column = match column_match {
                WriteColumnMatch::ByName => extended
                    .columns
                    .iter_mut()
                    .find(|c| spark_case_insensitive_name_eq(&c.name, field.name())),
                _ => extended.columns.get_mut(index),
            };
            let Some(column) = column else {
                if merge_schema {
                    extended
                        .columns
                        .push(Self::table_column_from_format_field(field));
                }
                continue;
            };
            // Nested fields have already been aligned, including additions.
            if (column.data_type.is_nested() && field.data_type().is_nested())
                || widening.as_ref().is_some_and(|delta| {
                    delta.supports_type_widening(&column.data_type, field.data_type())
                })
            {
                column.data_type = field.data_type().clone();
            }
        }
        Ok(extended)
    }

    pub(super) fn capture_replace_using_source_keys(
        &self,
        columns: &[String],
        source_keys: &mut Vec<FieldRef>,
        original_schema: &Schema,
        resolved_schema: &DFSchema,
    ) -> PlanResult<()> {
        if !source_keys.is_empty() {
            return Ok(());
        }
        let matches = |a: &str, b: &str| {
            a == b || (!self.config.case_sensitive && spark_case_insensitive_name_eq(a, b))
        };
        for field in original_schema.fields() {
            if !field.data_type().is_nested()
                || !columns.iter().any(|key| matches(field.name(), key))
            {
                continue;
            }
            if let Some(target) = resolved_schema
                .fields()
                .iter()
                .find(|f| matches(field.name(), f.name()))
            {
                // Keep the source order with resolved field names. With
                // mergeSchema the final table order is only known to Delta.
                let key_type = super::delta::replace_matching_nested_type(
                    target.as_ref(),
                    field.as_ref(),
                    &WriteColumnMatch::ByName,
                    true,
                    true,
                    false,
                    None,
                )?;
                source_keys.push(Arc::new(field.as_ref().clone().with_data_type(key_type)));
            }
        }
        Ok(())
    }

    pub(super) fn align_replace_matching_columns(
        &self,
        input: LogicalPlan,
        mode: &WriteMode,
        column_match: &WriteColumnMatch,
        info: &TableInfo,
        sql_insert: bool,
        merge_schema: bool,
    ) -> PlanResult<LogicalPlan> {
        let Some(columns) = mode.replace_matching_keys() else {
            return Ok(input);
        };
        let widening = self.delta_write_widening(
            info,
            merge_schema && matches!(column_match, WriteColumnMatch::ByPosition),
        )?;
        let mut exprs = input
            .schema()
            .columns()
            .into_iter()
            .map(col)
            .collect::<Vec<_>>();
        let mut changed = false;
        for (index, (expr, field)) in exprs.iter_mut().zip(input.schema().fields()).enumerate() {
            let target = match column_match {
                WriteColumnMatch::ByName => info
                    .columns
                    .iter()
                    .find(|c| spark_case_insensitive_name_eq(&c.name, field.name())),
                _ => info.columns.get(index),
            };
            let Some(target) = target else { continue };
            let key = columns
                .iter()
                .any(|name| spark_case_insensitive_name_eq(name, &target.name));
            let target_field = target.field();
            let assigned = super::delta::replace_matching_nested_type(
                &target_field,
                field.as_ref(),
                column_match,
                key,
                sql_insert,
                merge_schema,
                widening.as_deref(),
            )?;
            let mut value = expr.clone();
            let mut current_type = field.data_type().clone();
            let mut col_changed = false;
            if &assigned != field.data_type() {
                let assigned_field = if is_variant_storage_field(&target_field)
                    && is_variant_storage_field(field.as_ref())
                {
                    field.as_ref().clone().with_data_type(assigned)
                } else if is_variant_storage_field(&target_field) {
                    target_field
                        .clone()
                        .with_name(field.name())
                        .with_data_type(assigned)
                } else {
                    Field::new(field.name(), assigned, field.is_nullable())
                };
                // Legacy casts can introduce nulls even for non-null input children.
                let assigned_field = if self.config.store_assignment_policy
                    == StoreAssignmentPolicy::Legacy
                    && assigned_field.data_type().is_nested()
                {
                    nullable_query_field(&assigned_field)
                } else {
                    assigned_field
                };
                if let Some(converted) =
                    self.replace_matching_cast(value.clone(), field.as_ref(), &assigned_field)?
                {
                    current_type = assigned_field.data_type().clone();
                    value = converted;
                    col_changed = true;
                } else if field.data_type().is_nested() && !is_variant_storage_field(field.as_ref())
                {
                    current_type = assigned_field.data_type().clone();
                    value = cast_struct_positionally(
                        value,
                        field.data_type(),
                        assigned_field.data_type(),
                        false,
                    );
                    col_changed = true;
                }
            }
            // By-name replacement already enforced nested field arity rules above:
            // SQL BY NAME requires all target struct fields, while DataFrameWriter
            // save()/saveAsTable() allows omitting nullable nested struct fields.
            // Align container-nested structs by name here without relaxing shared write casts.
            if matches!(column_match, WriteColumnMatch::ByName)
                && !merge_schema
                && needs_delta_nested_cast(&current_type, &target_field)
            {
                value = datafusion_expr::cast(value, target_field.data_type().clone());
                col_changed = true;
            }
            if col_changed {
                *expr = value.alias(field.name());
                changed = true;
            }
        }
        if !changed {
            return Ok(input);
        }
        Ok(LogicalPlanBuilder::new(input).project(exprs)?.build()?)
    }

    pub(super) fn validate_replace_matching(
        &self,
        mode: &WriteMode,
        input: &LogicalPlan,
        column_match: &WriteColumnMatch,
        info: &TableInfo,
        sql_insert: bool,
        merge_schema: bool,
    ) -> PlanResult<()> {
        let Some(columns) = mode.replace_matching_keys() else {
            return Ok(());
        };
        if matches!(column_match, WriteColumnMatch::ByPosition)
            && input.schema().fields().len() < info.columns.len()
        {
            return Err(PlanError::analysis(
                "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough data columns for REPLACE USING or REPLACE ON",
            ));
        }
        // Spark uses dynamic partition overwrite for insertInto on partitioned
        // tables even when the mode was set only on the session.
        if !sql_insert
            && matches!(column_match, WriteColumnMatch::ByPosition)
            && !info.partition_by.is_empty()
            && self.config.dynamic_partition_overwrite
        {
            return Err(PlanError::invalid(
                "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceUsing or replaceOn and dynamic partition overwrite",
            ));
        }
        let matches = |a: &str, b: &str| {
            a == b || (!self.config.case_sensitive && spark_case_insensitive_name_eq(a, b))
        };
        let mut misaligned = Vec::new();
        for key in columns {
            // Delta resolves writer keys as paths in both original schemas before
            // looking up the top-level column by its literal name for matching.
            if !sql_insert && let Some((root, suffix)) = key.split_once('.') {
                let path = suffix.split('.').collect::<Vec<_>>();
                let table = info
                    .columns
                    .iter()
                    .find(|c| matches(&c.name, root))
                    .map(|c| &c.data_type);
                let query = input
                    .schema()
                    .fields()
                    .iter()
                    .find(|f| matches(f.name(), root))
                    .map(|f| f.data_type());
                for (relation, data_type) in [("table", table), ("query", query)] {
                    if let Some(data_type) = data_type
                        && self
                            .resolve_potentially_nested_field(
                                col(Column::from_name(root)),
                                data_type,
                                &path,
                            )?
                            .is_some()
                    {
                        continue;
                    }
                    return Err(PlanError::analysis(format!(
                        "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in {relation}"
                    )));
                }
            }
            let Some(target) = info.columns.iter().position(|c| matches(&c.name, key)) else {
                return Err(PlanError::analysis(format!(
                    "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in table"
                )));
            };
            let mut sources = input
                .schema()
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, field)| matches(field.name(), key));
            let Some((source, _)) = sources.next() else {
                return Err(PlanError::analysis(format!(
                    "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in query"
                )));
            };
            if sources.next().is_some() {
                return Err(PlanError::analysis(format!(
                    "[AMBIGUOUS_REFERENCE] Reference `{key}` is ambiguous in query"
                )));
            }
            if !crate::resolver::data_type::is_orderable_field(&info.columns[target].field()) {
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] REPLACE USING cannot compare column `{key}` of type {}",
                    info.columns[target].data_type
                )));
            }
            if matches!(column_match, WriteColumnMatch::ByPosition) && source != target {
                misaligned.push(format!("`{key}`"));
            }
        }
        if !misaligned.is_empty() {
            return Err(PlanError::analysis(format!(
                "[INSERT_REPLACE_USING_DISALLOW_MISALIGNED_COLUMNS] Columns {} must have the same ordinal position in the table and source",
                misaligned.join(", ")
            )));
        }
        if matches!(column_match, WriteColumnMatch::ByName) {
            super::delta::validate_no_duplicate_delta_fields(input.schema().as_arrow().fields())?;
        }
        if !sql_insert && matches!(column_match, WriteColumnMatch::ByName) {
            Self::validate_delta_writer_columns(input.schema(), info, mode)?;
            self.validate_delta_write_types(input.schema(), info, merge_schema)?;
        }
        Ok(())
    }

    // Check the writer's columns before implicit NULLs can hide missing
    // partition columns or leave a Parquet file without any data fields.
    pub(super) fn validate_delta_writer_columns(
        input: &DFSchema,
        info: &TableInfo,
        mode: &WriteMode,
    ) -> PlanResult<()> {
        let supplied = input
            .fields()
            .iter()
            .filter(|f| !f.data_type().is_null())
            .collect::<Vec<_>>();
        // V1 computes missing values only for omitted columns. An explicit
        // NullType field suppresses that computation even though Delta drops it.
        let dropped_nulls =
            matches!(mode, WriteMode::Replace { .. }) && supplied.len() != input.fields().len();
        let generated = |c: &TableColumnStatus| {
            (c.generated_always_as.is_some() || c.identity.is_some() || info.has_column_default(c))
                && (!dropped_nulls
                    || !input
                        .fields()
                        .iter()
                        .any(|field| spark_case_insensitive_name_eq(field.name(), &c.name)))
        };
        let mut partitions = info.columns.iter().filter(|c| c.is_partition);
        if let Some(column) = partitions.find(|c| {
            !generated(c)
                && !supplied
                    .iter()
                    .any(|f| spark_case_insensitive_name_eq(f.name(), &c.name))
        }) {
            return Err(PlanError::analysis(format!(
                "[DELTA_PARTITION_COLUMN_NOT_FOUND] Partition column `{}` not found in schema",
                column.name
            )));
        }
        // Delta drops untyped NULL columns before writing Parquet.
        if supplied.is_empty() && !info.columns.iter().any(generated) {
            return Err(PlanError::analysis(
                "Cannot write a schema with an empty group",
            ));
        }
        if info.columns.iter().any(|c| c.is_partition)
            && supplied.iter().all(|f| {
                info.columns
                    .iter()
                    .any(|c| c.is_partition && spark_case_insensitive_name_eq(f.name(), &c.name))
            })
            && !info.columns.iter().any(|c| !c.is_partition && generated(c))
        {
            let reason = if dropped_nulls {
                "NULL_TYPE_COLUMNS_DROPPED"
            } else {
                "ALL_PARTITION_COLUMNS"
            };
            return Err(PlanError::analysis(format!(
                "[DELTA_NON_PARTITION_COLUMN_ABSENT.{reason}] Data written into Delta needs to contain at least one non-partitioned column",
            )));
        }
        for field in input.fields() {
            if super::delta::has_untyped_collection_element(field.data_type(), false) {
                return Err(PlanError::analysis(format!(
                    "[DELTA_COMPLEX_TYPE_COLUMN_CONTAINS_NULL_TYPE] Found nested NullType in column `{}`",
                    field.name()
                )));
            }
        }
        Ok(())
    }

    pub(super) fn validate_delta_write_types(
        &self,
        input: &DFSchema,
        info: &TableInfo,
        merge_schema: bool,
    ) -> PlanResult<()> {
        let widening = self.delta_write_widening(info, merge_schema)?;
        for field in input.fields() {
            if let Some(column) = info
                .columns
                .iter()
                .find(|c| spark_case_insensitive_name_eq(&c.name, field.name()))
                && !super::delta::compatible_delta_write_type(
                    &column.field(),
                    field.as_ref(),
                    merge_schema,
                    widening.as_deref(),
                )
            {
                return Err(PlanError::analysis(format!(
                    "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge fields '{}' and '{}'",
                    column.name,
                    field.name()
                )));
            }
        }
        Ok(())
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
            if !supplied.insert(index)
                || !fields_have_same_logical_type(field.as_ref(), &column.field())
            {
                return false;
            }
        }
        true
    }

    fn rewrite_standard_write_input_by_name(
        &self,
        input: LogicalPlan,
        table_schema: &Schema,
        allow_positional_struct_cast: bool,
    ) -> PlanResult<LogicalPlan> {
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
                        let expr = self.cast_to_column_with_mode(
                            col(Column::from_name(f.name())),
                            field,
                            input.schema(),
                            allow_positional_struct_cast,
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
                        .map_err(|_| PlanError::invalid(format!("ambiguous column: {name}")))
                        .map(|expr| expr.alias(name))
                }
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(LogicalPlanBuilder::new(input).project(expr)?.build()?)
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
                        let expr = self.cast_to_column_with_mode(
                            col(column),
                            field,
                            input.schema(),
                            true,
                        )?;
                        Ok(Self::make_nullable_if_needed(expr, field, input.schema())?
                            .alias(field.name()))
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(LogicalPlanBuilder::new(input).project(expr)?.build()?)
            }
            WriteColumnMatch::ByName => {
                self.rewrite_standard_write_input_by_name(input, &table_schema, false)
            }
            WriteColumnMatch::ByColumns { columns, by_name } => {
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
                self.rewrite_standard_write_input_by_name(plan, &table_schema, !by_name)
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
    pub(super) async fn rewrite_write_input_with_column_expressions(
        &self,
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let table_field_count = info.columns.len();
        let provided_by_input = Self::classify_input_to_table_columns(&input, &column_match, info)?;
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
        let allow_positional_struct_cast = column_match.allows_positional_struct_cast();
        let mut intermediate_aliases: Vec<Expr> = Vec::new();
        for (idx, provided) in provided_by_input.iter().enumerate() {
            let col = &info.columns[idx];
            if col.generated_always_as.is_some() {
                if let Some(user_expr) = provided {
                    let check_id = state.register_hidden_field_name(format!("{}__user", col.name));
                    let cast_expr = self.cast_to_column_with_mode(
                        user_expr.clone(),
                        &col.field(),
                        input.schema(),
                        allow_positional_struct_cast,
                    )?;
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
                    let cast_expr = self.cast_to_column_with_mode(
                        user_expr.clone(),
                        &col.field(),
                        input.schema(),
                        allow_positional_struct_cast,
                    )?;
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
            let cast_expr = self.cast_to_column_with_mode(
                input_expr,
                &col.field(),
                input.schema(),
                provided.is_some() && allow_positional_struct_cast,
            )?;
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
        let check_schema = if gen_check_field_ids.iter().any(Option::is_some) {
            super::delta::delta_constraint_schema(&intermediate_schema, state)?
        } else {
            Arc::clone(&intermediate_schema)
        };
        for (idx, col) in info.columns.iter().enumerate() {
            let Some(gen_expr_str) = col.generated_always_as.as_deref() else {
                continue;
            };
            let spec_expr = parse_delta_generation_expr(gen_expr_str)?;
            let schema = if gen_check_field_ids[idx].is_some() {
                &check_schema
            } else {
                &intermediate_schema
            };
            let mut resolved = self.resolve_expression(spec_expr, schema, state).await?;
            if state.config().omitted_struct_fields.is_some() && col.data_type.is_nested() {
                // Compare the incoming shapes before casting. A by-name cast
                // can silently drop children or insert NULLs, making a supplied
                // value appear equal to a different generated struct.
                let generated = resolved.get_type(schema)?;
                if let Some(check_id) = &gen_check_field_ids[idx] {
                    let supplied = schema.field_with_unqualified_name(check_id)?.data_type();
                    if !nested_struct_fields_subset(&generated, supplied)
                        || !nested_struct_fields_subset(supplied, &generated)
                    {
                        return Err(PlanError::analysis(format!(
                            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot compare generated column `{}` of type {supplied} with expression `{gen_expr_str}` of type {generated}",
                            col.name
                        )));
                    }
                } else if !nested_struct_fields_subset(&generated, &col.data_type) {
                    return Err(PlanError::analysis(format!(
                        "[DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH] Expression `{gen_expr_str}` adds fields outside generated column `{}`",
                        col.name
                    )));
                } else if needs_delta_nested_cast(&generated, &col.field()) {
                    resolved = datafusion_expr::cast(resolved, col.data_type.clone());
                }
            }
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
    pub(super) fn classify_input_to_table_columns(
        input: &LogicalPlan,
        column_match: &WriteColumnMatch,
        info: &TableInfo,
    ) -> PlanResult<Vec<Option<Expr>>> {
        let input_cols = input.schema().columns();
        let input_field_count = input_cols.len();
        let table_field_count = info.columns.len();
        let required_count = info
            .columns
            .iter()
            .filter(|column| !info.column_is_omittable(column, column_match))
            .count();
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
                let names_match: fn(&str, &str) -> bool =
                    if info.format.eq_ignore_ascii_case("delta") {
                        spark_case_insensitive_name_eq
                    } else {
                        str::eq_ignore_ascii_case
                    };
                for field in input.schema().fields() {
                    if !info
                        .columns
                        .iter()
                        .any(|column| names_match(&column.name, field.name()))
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
                        .filter(|f| names_match(f.name(), &table_col.name));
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
            WriteColumnMatch::ByColumns { columns, .. } => {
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

    pub(super) fn typed_null_literal(field: &Field) -> PlanResult<Expr> {
        let meta = type_metadata(&FieldMetadata::new_from_field(field));
        Ok(Expr::Literal(
            ScalarValue::try_from(field.data_type())?,
            (!meta.is_empty()).then_some(meta),
        ))
    }

    pub(super) async fn resolve_default_input_expressions(
        &self,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Expr>> {
        let empty_schema = Arc::new(DFSchema::empty());
        let mut out = Vec::with_capacity(info.columns.len());
        for column in &info.columns {
            let target_field = column.field();
            let expr = if let Some(value) = info.default_values.get(&column.name) {
                let meta = type_metadata(&FieldMetadata::new_from_field(&target_field));
                Expr::Literal(value.clone(), (!meta.is_empty()).then_some(meta))
            } else if let Some(default) = column.default.as_deref() {
                self.resolve_column_default_expression(default, &empty_schema, state)
                    .await?
            } else {
                Self::typed_null_literal(&target_field)?
            };
            let expr = self.cast_to_column(expr, &target_field, &empty_schema)?;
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

    pub(super) fn rewrite_default_column_values_in_input(
        &self,
        input: LogicalPlan,
        provided_by_input: &[Option<Expr>],
        default_input_exprs: &[Expr],
    ) -> PlanResult<LogicalPlan> {
        if !Self::plan_has_default_column_value(&input)? {
            return Ok(input);
        }

        let input_schema = input.schema();
        let mut target_by_input = vec![None; input_schema.fields().len()];
        for (target_idx, provided) in provided_by_input.iter().enumerate() {
            let Some(Expr::Column(column)) = provided else {
                continue;
            };
            let Ok(input_idx) = input_schema.index_of_column(column) else {
                continue;
            };
            target_by_input[input_idx] = Some(target_idx);
        }

        let input = self.rewrite_values_default_column_values(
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
        &self,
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
                                if Self::expr_contains_default_column_value(&expr)? {
                                    let Some(default_expr) = target_by_input
                                        .get(idx)
                                        .and_then(|x| *x)
                                        .and_then(|target_idx| default_input_exprs.get(target_idx))
                                    else {
                                        return Err(PlanError::invalid(
                                            "DEFAULT could not be matched to a target column",
                                        ));
                                    };
                                    Ok(default_expr.clone())
                                } else {
                                    Ok(expr)
                                }
                            })
                            .collect::<PlanResult<Vec<_>>>()
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                self.build_coerced_values_plan(rows)
            }
            LogicalPlan::Projection(projection) => {
                let child_schema = projection.input.schema();
                let mut child_targets = vec![None; child_schema.fields().len()];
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
                    let Ok(child_idx) = child_schema.index_of_column(child_column) else {
                        continue;
                    };
                    child_targets[child_idx] = Some(*target_idx);
                }
                let input = self.rewrite_values_default_column_values(
                    Arc::unwrap_or_clone(projection.input),
                    &child_targets,
                    default_input_exprs,
                )?;
                Ok(LogicalPlan::Projection(Projection::try_new(
                    projection.expr,
                    Arc::new(input),
                )?))
            }
            LogicalPlan::SubqueryAlias(alias) => {
                let input = self.rewrite_values_default_column_values(
                    Arc::unwrap_or_clone(alias.input),
                    target_by_input,
                    default_input_exprs,
                )?;
                Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                    Arc::new(input),
                    alias.alias,
                )?))
            }
            other => Ok(other),
        }
    }

    pub(super) fn plan_has_default_column_value(plan: &LogicalPlan) -> PlanResult<bool> {
        Ok(Self::plan_has_default_column_value_inner(plan)?)
    }

    fn plan_has_default_column_value_inner(plan: &LogicalPlan) -> datafusion_common::Result<bool> {
        exists_in_plan_or_cte_definitions(plan, &mut |node| {
            let mut found = false;
            node.apply_expressions(|expr| {
                expr.apply(|sub| {
                    let has_default = match sub {
                        Expr::ScalarSubquery(sq) => {
                            Self::plan_has_default_column_value_inner(&sq.subquery)?
                        }
                        Expr::Exists(exists) => {
                            Self::plan_has_default_column_value_inner(&exists.subquery.subquery)?
                        }
                        Expr::InSubquery(in_sq) => {
                            Self::plan_has_default_column_value_inner(&in_sq.subquery.subquery)?
                        }
                        Expr::SetComparison(set_cmp) => {
                            Self::plan_has_default_column_value_inner(&set_cmp.subquery.subquery)?
                        }
                        _ => Self::is_default_column_value_expr(sub),
                    };
                    if has_default {
                        found = true;
                        Ok(TreeNodeRecursion::Stop)
                    } else {
                        Ok(TreeNodeRecursion::Continue)
                    }
                })?;
                if found {
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            })?;
            Ok(found)
        })
    }

    fn make_nullable_if_needed(expr: Expr, field: &Field, schema: &DFSchema) -> PlanResult<Expr> {
        if field.is_nullable() && !expr.nullable(schema)? {
            let has_top_type_meta = TYPE_METADATA_KEYS
                .iter()
                .any(|&key| field.metadata().contains_key(key));
            let null = Self::typed_null_literal(field)?;
            let widened = when(lit(true), expr).otherwise(null)?;
            Ok(if has_top_type_meta {
                cast_with_type_metadata(widened, field)
            } else {
                widened
            })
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

    fn find_last_write_option<'a>(
        options: &'a [OptionLayer],
        keys: &[&str],
    ) -> Option<(&'a str, &'a str)> {
        let matches_key = |candidate_key: &str| {
            keys.iter()
                .any(|expected| candidate_key.eq_ignore_ascii_case(expected))
        };
        for layer in options.iter().rev() {
            if let OptionLayer::OptionList { items } = layer {
                for (key, value) in items.iter().rev() {
                    if matches_key(key) {
                        return Some((key.as_str(), value.as_str()));
                    }
                }
            }
        }
        None
    }

    // An append never evaluates replaceWhere. Inspect references without binding
    // functions or resolving the predicate against the incoming rows.
    fn delta_append_predicate(
        &self,
        sql: &str,
        target_alias: Option<&str>,
    ) -> DeltaAppendPredicate {
        use spec::Expr;

        let expr = match sail_sql_analyzer::parser::parse_expression(sql)
            .and_then(sail_sql_analyzer::expression::from_ast_expression)
        {
            Ok(expr) => expr,
            Err(error) => return DeltaAppendPredicate::Invalid(error.to_string()),
        };
        let case_sensitive = self.config.case_sensitive;
        let matches_alias = |alias: &str| {
            target_alias.is_some_and(|target| {
                target == alias
                    || (!case_sensitive && spark_case_insensitive_name_eq(target, alias))
            })
        };
        let mut names = vec![];
        let mut data_filter = false;
        visit_expression_with_lambda_scope(&expr, false, &mut |expr, in_lambda| match expr {
            // Spark parses all names in lambda bodies as unresolved lambda variables.
            // They do not contribute attribute references before lambda binding.
            Expr::UnresolvedAttribute { name, .. } if !in_lambda => match name.parts() {
                [column] => names.push(column.as_ref().to_owned()),
                [alias, column] if matches_alias(alias.as_ref()) => {
                    names.push(column.as_ref().to_owned())
                }
                _ => data_filter = true,
            },
            Expr::ScalarSubquery { .. } | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                data_filter = true
            }
            _ => {}
        });
        if data_filter {
            DeltaAppendPredicate::DataFilter
        } else {
            DeltaAppendPredicate::Columns {
                names,
                case_sensitive,
            }
        }
    }

    pub(super) fn resolve_delta_layout_mode(
        &self,
        mode: WriteMode,
        info: &TableInfo,
        options: &[OptionLayer],
    ) -> PlanResult<WriteMode> {
        if !info.format.eq_ignore_ascii_case("delta") || !Self::is_delta_layout_write(options) {
            return Ok(mode);
        }
        // Spark lowers insertInto to a dynamic partition overwrite from the session
        // before Delta evaluates the writer options, even with an explicit static mode.
        let mode = if matches!(mode, WriteMode::Truncate)
            && self.config.dynamic_partition_overwrite
            && !info.partition_by.is_empty()
        {
            WriteMode::TruncatePartitions
        } else {
            mode
        };
        let Some((_, predicate)) =
            Self::find_last_write_option(options, &["replaceWhere", "replace_where"])
        else {
            return Ok(mode);
        };
        match mode {
            WriteMode::Truncate => WriteMode::truncate_where(predicate.to_owned()),
            WriteMode::TruncateIf { ref condition } if condition.source.is_none() => {
                Err(PlanError::invalid(
                    "[DELTA_REPLACE_WHERE_IN_OVERWRITE] Cannot combine replaceWhere with overwrite by filter",
                ))
            }
            WriteMode::TruncatePartitions if info.partition_by.is_empty() => {
                WriteMode::truncate_where(predicate.to_owned())
            }
            WriteMode::TruncatePartitions => Err(PlanError::invalid(
                "[DELTA_REPLACE_WHERE_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot combine dynamic partition overwrite with replaceWhere",
            )),
            mode => Ok(mode),
        }
    }

    pub(super) fn is_delta_layout_write(options: &[OptionLayer]) -> bool {
        Self::find_last_write_option(options, &["dataChange", "data_change"])
            .is_some_and(|(_, value)| value.eq_ignore_ascii_case("false"))
    }

    pub(super) fn resolve_boolean_write_option(
        options: &[OptionLayer],
        keys: &[&str],
    ) -> PlanResult<Option<bool>> {
        match Self::find_last_write_option(options, keys) {
            Some((key, value)) => parse_bool(key, value)
                .map(Some)
                .map_err(|err| PlanError::invalid(err.to_string())),
            None => Ok(None),
        }
    }

    pub(super) fn resolve_delta_partition_overwrite_mode(
        options: &[OptionLayer],
        session_default: bool,
    ) -> PlanResult<bool> {
        let Some((_, raw)) = Self::find_last_write_option(
            options,
            &["partitionOverwriteMode", "partition_overwrite_mode"],
        ) else {
            return Ok(session_default);
        };
        if raw.eq_ignore_ascii_case("dynamic") {
            Ok(true)
        } else if raw.eq_ignore_ascii_case("static") {
            Ok(false)
        } else {
            Err(PlanError::invalid(format!(
                "Invalid partitionOverwriteMode: {raw}"
            )))
        }
    }

    fn resolve_partition_columns_against_schema(
        partition_by: Vec<CatalogPartitionField>,
        schema: &Schema,
        case_sensitive: bool,
    ) -> PlanResult<Vec<CatalogPartitionField>> {
        let names_match = |left: &str, right: &str| {
            if case_sensitive {
                left == right
            } else {
                spark_case_insensitive_name_eq(left, right)
            }
        };
        let mut resolved_fields = Vec::with_capacity(partition_by.len());
        let mut seen: Vec<(String, Option<PartitionTransform>)> =
            Vec::with_capacity(partition_by.len());
        for mut field in partition_by {
            if case_sensitive {
                if let Some(col) = schema.fields().iter().find(|f| f.name() == &field.column) {
                    field.column = col.name().clone();
                }
            } else {
                let mut matches = schema
                    .fields()
                    .iter()
                    .filter(|f| spark_case_insensitive_name_eq(f.name(), &field.column));
                if let Some(first) = matches.next() {
                    if matches.next().is_some() {
                        return Err(PlanError::analysis(format!(
                            "ambiguous partition column '{}'",
                            field.column
                        )));
                    }
                    field.column = first.name().clone();
                }
            }
            if seen.iter().any(|(existing, transform)| {
                names_match(existing, &field.column) && transform == &field.transform
            }) {
                return Err(PlanError::analysis(format!(
                    "duplicate partition column '{}'",
                    field.column
                )));
            }
            seen.push((field.column.clone(), field.transform));
            resolved_fields.push(field);
        }
        Ok(resolved_fields)
    }

    fn take_listing_partition_overwrite_mode(
        options: &mut [OptionLayer],
        is_data_source_target: bool,
        validate: bool,
    ) -> PlanResult<Option<bool>> {
        let mut last_value = None;
        for layer in options.iter_mut() {
            match layer {
                OptionLayer::OptionList { items } => {
                    items.retain(|(key, value)| {
                        if key.eq_ignore_ascii_case("partitionOverwriteMode")
                            || key.eq_ignore_ascii_case("partition_overwrite_mode")
                        {
                            if is_data_source_target {
                                last_value = Some(value.clone());
                            }
                            false
                        } else {
                            true
                        }
                    });
                }
                OptionLayer::TablePropertyList { items } if !is_data_source_target => {
                    for (key, value) in items.iter() {
                        if key.eq_ignore_ascii_case("option.partitionOverwriteMode")
                            || key.eq_ignore_ascii_case("option.partition_overwrite_mode")
                        {
                            last_value = Some(value.clone());
                        }
                    }
                }
                _ => {}
            }
        }
        if !validate {
            return Ok(None);
        }
        match last_value.as_deref().map(str::trim) {
            None => Ok(None),
            Some(value) if value.eq_ignore_ascii_case("dynamic") => Ok(Some(true)),
            Some(value) if value.eq_ignore_ascii_case("static") => Ok(Some(false)),
            Some(other) => Err(PlanError::invalid(format!(
                "Invalid partitionOverwriteMode: {other}"
            ))),
        }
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

#[derive(Clone)]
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
    fn delta_type_widening_enabled(&self) -> bool {
        self.properties.iter().any(|(key, value)| {
            key.eq_ignore_ascii_case("delta.enableTypeWidening")
                && value.eq_ignore_ascii_case("true")
        })
    }

    fn has_column_expressions(&self) -> bool {
        self.columns.iter().any(|c| {
            c.generated_always_as.is_some() || self.has_column_default(c) || c.identity.is_some()
        })
    }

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
        registry: &DataSourceRegistry,
        case_sensitive: bool,
    ) -> PlanResult<()> {
        if !self.format.eq_ignore_ascii_case("iceberg")
            && !self.format.eq_ignore_ascii_case("delta")
            && !self.is_empty_or_equivalent_partitioning(&info.partition_by, case_sensitive)
        {
            return Err(PlanError::invalid(
                "cannot specify a different partitioning when writing to an existing table",
            ));
        }
        if !self.is_empty_or_equivalent_bucketing(&info.bucket_by, &info.sort_order) {
            return Err(PlanError::invalid(
                "cannot specify a different bucketing when writing to an existing table",
            ));
        }
        if !format.is_empty() && !format.eq_ignore_ascii_case(&self.format) {
            let resolved_write = registry
                .get_data_source_if_registered(format)?
                .map(|source| source.name().to_string());
            let resolved_table = registry
                .get_data_source_if_registered(&self.format)?
                .map(|source| source.name().to_string());
            if resolved_write.is_none() || resolved_write != resolved_table {
                return Err(PlanError::invalid(format!(
                    "the format '{}' does not match the table data source format '{}'",
                    format, self.format
                )));
            }
        }
        Ok(())
    }

    fn is_empty_or_equivalent_partitioning(
        &self,
        partition_by: &[CatalogPartitionField],
        case_sensitive: bool,
    ) -> bool {
        partition_by.is_empty()
            || (partition_by.len() == self.partition_by.len()
                && partition_by
                    .iter()
                    .zip(self.partition_by.iter())
                    .all(|(a, b)| Self::partition_fields_match(a, b, case_sensitive)))
    }

    fn partition_fields_match(
        a: &CatalogPartitionField,
        b: &CatalogPartitionField,
        case_sensitive: bool,
    ) -> bool {
        fn normalize_transform(
            transform: Option<PartitionTransform>,
        ) -> Option<PartitionTransform> {
            match transform {
                None | Some(PartitionTransform::Identity) => None,
                Some(transform) => Some(transform),
            }
        }

        let name_matches = if case_sensitive {
            a.column == b.column
        } else {
            spark_case_insensitive_name_eq(&a.column, &b.column)
        };
        name_matches && normalize_transform(a.transform) == normalize_transform(b.transform)
    }

    fn is_empty_or_equivalent_bucketing(
        &self,
        bucket_by: &Option<BucketBy>,
        sort_by: &[Sort],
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
                        .all(|(a, b)| a.eq_ignore_ascii_case(b))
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
                            nulls_first: _,
                        } = a
                        else {
                            return false;
                        };
                        name.eq_ignore_ascii_case(&b.column) && *asc == b.ascending
                    })
            }
        };
        bucket_by_match && sort_by_match
    }
}

pub(super) fn needs_delta_nested_cast(source: &DataType, target: &Field) -> bool {
    source != target.data_type()
        && !is_variant_storage_field(target)
        && requires_nested_struct_cast(source, target.data_type())
        && nested_struct_fields_subset(source, target.data_type())
        && validate_data_type_compatibility(target.name(), source, target.data_type()).is_ok()
}

fn nested_struct_fields_subset(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (DataType::Struct(src), DataType::Struct(dst)) => src.iter().all(|s| {
            dst.iter()
                .find(|d| d.name() == s.name())
                .is_some_and(|d| nested_struct_fields_subset(s.data_type(), d.data_type()))
        }),
        (DataType::List(s), DataType::List(t))
        | (DataType::LargeList(s), DataType::LargeList(t))
        | (DataType::ListView(s), DataType::ListView(t))
        | (DataType::LargeListView(s), DataType::LargeListView(t)) => {
            nested_struct_fields_subset(s.data_type(), t.data_type())
        }
        (DataType::FixedSizeList(s, sn), DataType::FixedSizeList(t, tn)) if sn == tn => {
            nested_struct_fields_subset(s.data_type(), t.data_type())
        }
        (DataType::Map(s, _), DataType::Map(t, _)) => match (s.data_type(), t.data_type()) {
            (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == 2 && tf.len() == 2 => {
                nested_struct_fields_subset(sf[0].data_type(), tf[0].data_type())
                    && nested_struct_fields_subset(sf[1].data_type(), tf[1].data_type())
            }
            _ => false,
        },
        (DataType::Dictionary(_, s), DataType::Dictionary(_, t)) => {
            nested_struct_fields_subset(s, t)
        }
        _ => true,
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use datafusion::execution::context::SessionConfig;
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use sail_catalog::error::CatalogResult;
    use sail_catalog::lakehouse::{
        BeginTableAccessRequest, LakehouseCapability, TableAccessPurpose, TableAccessSession,
    };
    use sail_catalog::manager::CatalogManagerOptions;
    use sail_catalog::provider::{
        AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateViewOptions,
        DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
    };
    use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};

    use super::*;
    use crate::config::PlanConfig;

    const LOCATION: &str = "memory:///warehouse/items";

    fn unsupported<T>() -> CatalogResult<T> {
        Err(CatalogError::NotSupported(
            "unused test catalog operation".to_string(),
        ))
    }

    struct AccessRecordingCatalog {
        accesses: Mutex<Vec<(LakehouseOperation, TableAccessPurpose)>>,
    }

    #[async_trait]
    impl CatalogProvider for AccessRecordingCatalog {
        fn get_name(&self) -> &str {
            "iceberg"
        }

        fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
            vec![
                LakehouseCapability::IcebergRestCommit,
                LakehouseCapability::CredentialVending,
            ]
        }

        async fn begin_table_access(
            &self,
            _database: &Namespace,
            _table: &str,
            request: BeginTableAccessRequest,
        ) -> CatalogResult<TableAccessSession> {
            self.accesses
                .lock()
                .unwrap()
                .push((request.context.operation, request.purpose));
            Err(CatalogError::NotSupported(
                "recording test catalog".to_string(),
            ))
        }

        async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
            Ok(DatabaseStatus {
                catalog: self.get_name().to_string(),
                database: database.clone().into(),
                comment: None,
                location: None,
                properties: vec![],
            })
        }

        async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
            Ok(TableStatus {
                catalog: Some(self.get_name().to_string()),
                database: database.clone().into(),
                name: table.to_string(),
                kind: TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some(LOCATION.to_string()),
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
                catalog_metadata: vec![],
            })
        }

        async fn alter_table(
            &self,
            _: &Namespace,
            _: &str,
            _: AlterTableOptions,
        ) -> CatalogResult<()> {
            unsupported()
        }
        async fn create_database(
            &self,
            _: &Namespace,
            _: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unsupported()
        }
        async fn list_databases(
            &self,
            _: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            unsupported()
        }
        async fn drop_database(&self, _: &Namespace, _: DropDatabaseOptions) -> CatalogResult<()> {
            unsupported()
        }
        async fn create_table(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unsupported()
        }
        async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unsupported()
        }
        async fn drop_table(
            &self,
            _: &Namespace,
            _: &str,
            _: DropTableOptions,
        ) -> CatalogResult<()> {
            unsupported()
        }
        async fn create_view(
            &self,
            _: &Namespace,
            _: &str,
            _: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unsupported()
        }
        async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
            unsupported()
        }
        async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unsupported()
        }
        async fn drop_view(&self, _: &Namespace, _: &str, _: DropViewOptions) -> CatalogResult<()> {
            unsupported()
        }
    }

    fn test_session() -> (SessionContext, Arc<AccessRecordingCatalog>) {
        let catalog = Arc::new(AccessRecordingCatalog {
            accesses: Mutex::new(Vec::new()),
        });
        let name = catalog.get_name().to_string();
        let manager = CatalogManager::try_new(CatalogManagerOptions {
            catalogs: std::iter::once((name.clone(), catalog.clone() as Arc<dyn CatalogProvider>))
                .collect(),
            default_catalog: name,
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })
        .unwrap();
        let config = SessionConfig::new().with_extension(Arc::new(manager));
        let ctx = SessionContext::new_with_config(config);
        ctx.runtime_env().register_object_store(
            &url::Url::parse(LOCATION).unwrap(),
            Arc::new(InMemory::new()),
        );
        (ctx, catalog)
    }

    fn recorded_accesses(
        catalog: &AccessRecordingCatalog,
    ) -> Vec<(LakehouseOperation, TableAccessPurpose)> {
        catalog.accesses.lock().unwrap().clone()
    }

    fn empty_input() -> LogicalPlan {
        LogicalPlanBuilder::empty(false).build().unwrap()
    }

    async fn run_write(ctx: &SessionContext, table: &spec::ObjectName, mode: WriteMode) {
        let resolver = PlanResolver::new(ctx, Arc::new(PlanConfig::new().unwrap()));
        let builder = WritePlanBuilder::new()
            .with_target(WriteTarget::Table {
                table: table.clone(),
                column_match: WriteColumnMatch::ByPosition,
            })
            .with_mode(mode);
        let _ = resolver
            .resolve_write_with_builder(empty_input(), builder, &mut PlanResolverState::new())
            .await;
    }

    #[tokio::test]
    async fn write_target_requests_expected_storage_access_per_mode() {
        let table = spec::ObjectName::from(vec!["iceberg", "default", "items"]);

        // Direct write requests DataWrite; IgnoreIfExists requests DataRead.
        for (mode, expected) in [
            (
                WriteMode::Append {
                    error_if_absent: true,
                },
                (LakehouseOperation::Write, TableAccessPurpose::DataWrite),
            ),
            (
                WriteMode::IgnoreIfExists,
                (LakehouseOperation::Read, TableAccessPurpose::DataRead),
            ),
        ] {
            let (ctx, catalog) = test_session();
            run_write(&ctx, &table, mode).await;
            assert_eq!(recorded_accesses(&catalog), vec![expected]);
        }

        // Write after a prior read lookup still requests DataWrite for mutating modes.
        for mode in [
            WriteMode::Append {
                error_if_absent: true,
            },
            WriteMode::Replace {
                error_if_absent: false,
            },
            WriteMode::SaveAsTableOverwrite {
                replace_where: None,
            },
            WriteMode::Truncate,
        ] {
            let (ctx, catalog) = test_session();
            let resolver = PlanResolver::new(&ctx, Arc::new(PlanConfig::new().unwrap()));
            let _ = resolver
                .resolve_table_info(&table, &mut PlanResolverState::new())
                .await;
            run_write(&ctx, &table, mode).await;
            assert_eq!(
                recorded_accesses(&catalog),
                vec![
                    (LakehouseOperation::Read, TableAccessPurpose::DataRead),
                    (LakehouseOperation::Write, TableAccessPurpose::DataWrite),
                ]
            );
        }
    }

    #[test]
    fn take_listing_partition_overwrite_mode_reads_table_properties_for_table_targets()
    -> PlanResult<()> {
        let mut options = vec![
            OptionLayer::TablePropertyList {
                items: vec![(
                    "option.partitionOverwriteMode".to_string(),
                    "dynamic".to_string(),
                )],
            },
            OptionLayer::OptionList {
                items: vec![("partitionOverwriteMode".to_string(), "static".to_string())],
            },
        ];
        let mode = PlanResolver::take_listing_partition_overwrite_mode(&mut options, false, true)?;
        assert_eq!(mode, Some(true));
        assert!(matches!(
            &options[1],
            OptionLayer::OptionList { items } if items.is_empty()
        ));

        let mut ds_options = vec![OptionLayer::OptionList {
            items: vec![("partitionOverwriteMode".to_string(), "dynamic".to_string())],
        }];
        let ds_mode =
            PlanResolver::take_listing_partition_overwrite_mode(&mut ds_options, true, true)?;
        assert_eq!(ds_mode, Some(true));
        Ok(())
    }

    #[tokio::test]
    async fn delta_create_or_replace_keeps_memory_location_reservation_alive_in_plan()
    -> PlanResult<()> {
        use datafusion_common::DFSchemaRef;
        use datafusion_expr::{TableSource, UserDefinedLogicalNodeCore};
        use sail_catalog_memory::MemoryCatalogProvider;
        use sail_common_datafusion::datasource::{DataSource, DataSourceRegistry, SourceInfo};

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct ReservationHoldingNode {
            schema: DFSchemaRef,
            lakehouse_table: Option<LakehouseExecutionContext>,
        }

        impl PartialOrd for ReservationHoldingNode {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                self.lakehouse_table.partial_cmp(&other.lakehouse_table)
            }
        }

        impl UserDefinedLogicalNodeCore for ReservationHoldingNode {
            fn name(&self) -> &str {
                "ReservationHoldingNode"
            }

            fn inputs(&self) -> Vec<&LogicalPlan> {
                vec![]
            }

            fn schema(&self) -> &DFSchemaRef {
                &self.schema
            }

            fn expressions(&self) -> Vec<Expr> {
                vec![]
            }

            fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                write!(f, "ReservationHoldingNode")
            }

            fn with_exprs_and_inputs(
                &self,
                _exprs: Vec<Expr>,
                _inputs: Vec<LogicalPlan>,
            ) -> datafusion_common::Result<Self> {
                Ok(Self {
                    schema: self.schema.clone(),
                    lakehouse_table: self.lakehouse_table.clone(),
                })
            }
        }

        struct MockDeltaSource {
            recorded_location: Mutex<Option<String>>,
        }

        #[async_trait]
        impl DataSource for MockDeltaSource {
            fn name(&self) -> &str {
                "delta"
            }

            async fn create_source(
                &self,
                _ctx: &dyn datafusion::catalog::Session,
                _info: SourceInfo,
            ) -> datafusion_common::Result<Arc<dyn TableSource>> {
                datafusion_common::not_impl_err!("unused in reservation test")
            }

            async fn create_writer(
                &self,
                _ctx: &dyn datafusion::catalog::Session,
                info: SinkInfo,
            ) -> datafusion_common::Result<LogicalPlan> {
                if let SinkMode::ReplaceTable { replacement, .. } = &info.mode {
                    *self.recorded_location.lock().unwrap() = Some(replacement.location.clone());
                }
                Ok(LogicalPlan::Extension(Extension {
                    node: Arc::new(ReservationHoldingNode {
                        schema: info.input.schema().clone(),
                        lakehouse_table: info.lakehouse_table,
                    }),
                }))
            }
        }

        let warehouse_dir = std::env::temp_dir().join(format!(
            "sail_delta_replace_reservation_test_{}",
            std::process::id()
        ));
        let default_db = Namespace::try_from(vec!["default".to_string()])?;
        let managed_db = Namespace::try_from(vec!["managed_db".to_string()])?;
        let provider = Arc::new(MemoryCatalogProvider::new(
            "sail".to_string(),
            default_db,
            None,
        ));
        provider
            .create_database(
                &managed_db,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: Some(warehouse_dir.to_string_lossy().into_owned()),
                    properties: vec![],
                },
            )
            .await?;
        let manager = CatalogManager::try_new(CatalogManagerOptions {
            catalogs: std::iter::once((
                "sail".to_string(),
                provider.clone() as Arc<dyn CatalogProvider>,
            ))
            .collect(),
            default_catalog: "sail".to_string(),
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?;
        let mock_delta = Arc::new(MockDeltaSource {
            recorded_location: Mutex::new(None),
        });
        let registry = DataSourceRegistry::new();
        registry.register_data_source(mock_delta.clone())?;
        let config = SessionConfig::new()
            .with_extension(Arc::new(manager))
            .with_extension(Arc::new(registry));
        let ctx = SessionContext::new_with_config(config);

        let resolver = PlanResolver::new(&ctx, Arc::new(PlanConfig::new()?));
        let table = spec::ObjectName::from(vec!["managed_db", "new_managed_delta"]);
        let builder = WritePlanBuilder::new()
            .with_target(WriteTarget::Table {
                table,
                column_match: WriteColumnMatch::ByPosition,
            })
            .with_format("delta".to_string())
            .with_mode(WriteMode::Replace {
                error_if_absent: false,
            });
        let plan = resolver
            .resolve_write_with_builder(empty_input(), builder, &mut PlanResolverState::new())
            .await?;

        let reserved_location = mock_delta
            .recorded_location
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| PlanError::internal("replacement location should be recorded"))?;

        // While the resolved plan is alive, the location reservation must remain active
        // so concurrent location checks or DROP TABLE PURGE see the in-flight target.
        let local_dir = std::path::PathBuf::from(&reserved_location);
        assert!(
            provider
                .reserve_managed_table_location(
                    &managed_db,
                    "other_table",
                    &reserved_location,
                    Some(&local_dir),
                    true,
                )
                .await?
                .is_none(),
            "location reservation must remain held while the planned write is alive"
        );

        // Once the plan is dropped, the reservation is released cleanly.
        drop(plan);
        assert!(
            provider
                .reserve_managed_table_location(
                    &managed_db,
                    "other_table",
                    &reserved_location,
                    Some(&local_dir),
                    true,
                )
                .await?
                .is_some(),
            "location reservation must be released when the plan is dropped"
        );
        Ok(())
    }

    #[tokio::test]
    async fn delta_create_or_replace_rtas_delegates_location_equivalence_to_staging()
    -> PlanResult<()> {
        use sail_catalog::hive_format::{file_source_location, hadoop_storage_location};
        use sail_catalog::lakehouse::StagedTableReplacement;
        use sail_catalog::provider::StageTableOptions;
        use sail_catalog::utils::normalize_location_for_comparison;
        use sail_common_datafusion::catalog::{ReplacementAuthority, TableReplacement};
        use sail_common_datafusion::datasource::{DataSource, DataSourceRegistry, SourceInfo};

        struct GlueLikeRawLocationCatalog {
            raw_location: String,
            staged_locations: Mutex<Vec<Option<String>>>,
        }

        impl GlueLikeRawLocationCatalog {
            fn canonical_location(&self) -> String {
                file_source_location(self.raw_location.clone())
            }
        }

        #[async_trait]
        impl CatalogProvider for GlueLikeRawLocationCatalog {
            fn get_name(&self) -> &str {
                "glue"
            }

            async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
                Ok(DatabaseStatus {
                    catalog: self.get_name().to_string(),
                    database: database.clone().into(),
                    comment: None,
                    location: None,
                    properties: vec![],
                })
            }

            async fn get_table(
                &self,
                database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                Ok(TableStatus {
                    catalog: Some(self.get_name().to_string()),
                    database: database.clone().into(),
                    name: table.to_string(),
                    kind: TableKind::Table {
                        columns: vec![sail_common_datafusion::catalog::TableColumnStatus {
                            metadata: Default::default(),
                            name: "id".to_string(),
                            data_type: arrow::datatypes::DataType::Int64,
                            nullable: true,
                            comment: None,
                            default: None,
                            generated_always_as: None,
                            identity: None,
                            is_partition: false,
                            is_bucket: false,
                            is_cluster: false,
                        }],
                        comment: None,
                        constraints: vec![],
                        location: Some(self.canonical_location()),
                        format: "delta".to_string(),
                        partition_by: vec![],
                        sort_by: vec![],
                        bucket_by: None,
                        properties: vec![],
                        is_external: true,
                    },
                    catalog_metadata: vec![],
                })
            }

            async fn stage_table_replacement(
                &self,
                database: &Namespace,
                table: &str,
                options: StageTableOptions,
            ) -> CatalogResult<Option<StagedTableReplacement>> {
                let StageTableOptions::Definition(options) = options else {
                    return unsupported();
                };
                self.staged_locations
                    .lock()
                    .unwrap()
                    .push(options.location.clone());
                let existing_location = self.canonical_location();
                if options.location.as_ref().is_some_and(|location| {
                    let normalized_requested = normalize_location_for_comparison(location);
                    let normalized_requested_raw = normalize_location_for_comparison(
                        &hadoop_storage_location(location.clone()),
                    );
                    let normalized_existing = normalize_location_for_comparison(&existing_location);
                    let normalized_existing_raw =
                        normalize_location_for_comparison(&self.raw_location);
                    normalized_requested != normalized_existing
                        && normalized_requested != normalized_existing_raw
                        && normalized_requested_raw != normalized_existing_raw
                }) {
                    return Err(CatalogError::NotSupported(
                        "relocating a Delta table during replacement".into(),
                    ));
                }
                let mut catalog_table = vec![self.get_name().to_string()];
                catalog_table.extend(Vec::<String>::from(database.clone()));
                catalog_table.push(table.to_string());
                Ok(Some(StagedTableReplacement::without_credentials(
                    TableReplacement {
                        migration_backup: None,
                        catalog_table,
                        authority: ReplacementAuthority::Path {
                            catalog_generation: 0,
                            database_generation: 0,
                            table_generation: 0,
                        },
                        require_existing: options.mode.replace_requires_existing(),
                        existing: true,
                        columns: vec![],
                        comment: options.comment,
                        location: existing_location,
                        format: options.format,
                        partition_by: options.partition_by,
                        sort_by: options.sort_by,
                        cluster_by: options.cluster_by,
                        properties: vec![],
                        property_updates: options.properties,
                        is_external: true,
                    },
                )))
            }

            async fn alter_table(
                &self,
                _: &Namespace,
                _: &str,
                _: AlterTableOptions,
            ) -> CatalogResult<()> {
                unsupported()
            }
            async fn create_database(
                &self,
                _: &Namespace,
                _: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unsupported()
            }
            async fn list_databases(
                &self,
                _: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unsupported()
            }
            async fn drop_database(
                &self,
                _: &Namespace,
                _: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unsupported()
            }
            async fn create_table(
                &self,
                _: &Namespace,
                _: &str,
                _: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unsupported()
            }
            async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unsupported()
            }
            async fn drop_table(
                &self,
                _: &Namespace,
                _: &str,
                _: DropTableOptions,
            ) -> CatalogResult<()> {
                unsupported()
            }
            async fn create_view(
                &self,
                _: &Namespace,
                _: &str,
                _: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unsupported()
            }
            async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
                unsupported()
            }
            async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unsupported()
            }
            async fn drop_view(
                &self,
                _: &Namespace,
                _: &str,
                _: DropViewOptions,
            ) -> CatalogResult<()> {
                unsupported()
            }
        }

        struct RecordingDeltaSink {
            recorded: Mutex<Option<(String, Option<String>)>>,
        }

        #[async_trait]
        impl DataSource for RecordingDeltaSink {
            fn name(&self) -> &str {
                "delta"
            }

            async fn create_source(
                &self,
                _ctx: &dyn datafusion::catalog::Session,
                _info: SourceInfo,
            ) -> datafusion_common::Result<Arc<dyn datafusion_expr::TableSource>> {
                datafusion_common::not_impl_err!("unused in RTAS location test")
            }

            async fn create_writer(
                &self,
                _ctx: &dyn datafusion::catalog::Session,
                info: SinkInfo,
            ) -> datafusion_common::Result<LogicalPlan> {
                let path_option = find_write_option(&info.options, "path").map(str::to_string);
                if let SinkMode::ReplaceTable { replacement, .. } = &info.mode {
                    *self.recorded.lock().unwrap() =
                        Some((replacement.location.clone(), path_option));
                }
                Ok(info.input)
            }
        }

        let raw_location = "s3://bucket/literal%20root/a#1?x=2/t";
        let canonical_location = file_source_location(raw_location.to_string());
        assert_ne!(raw_location, canonical_location);

        let catalog = Arc::new(GlueLikeRawLocationCatalog {
            raw_location: raw_location.to_string(),
            staged_locations: Mutex::new(Vec::new()),
        });
        let manager = CatalogManager::try_new(CatalogManagerOptions {
            catalogs: std::iter::once((
                "glue".to_string(),
                catalog.clone() as Arc<dyn CatalogProvider>,
            ))
            .collect(),
            default_catalog: "glue".to_string(),
            default_database: vec!["db".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?;
        let sink = Arc::new(RecordingDeltaSink {
            recorded: Mutex::new(None),
        });
        let registry = DataSourceRegistry::new();
        registry.register_data_source(sink.clone())?;
        let config = SessionConfig::new()
            .with_extension(Arc::new(manager))
            .with_extension(Arc::new(registry));
        let ctx = SessionContext::new_with_config(config);
        let resolver = PlanResolver::new(&ctx, Arc::new(PlanConfig::new()?));
        let table = spec::ObjectName::from(vec!["glue", "db", "t"]);

        // 1. RTAS with explicit raw Glue LOCATION containing literal %20/#/? succeeds,
        // forwards the raw location to stage_table_replacement, and writes to the canonical URL.
        for error_if_absent in [true, false] {
            *sink.recorded.lock().unwrap() = None;
            let builder = WritePlanBuilder::new()
                .with_target(WriteTarget::Table {
                    table: table.clone(),
                    column_match: WriteColumnMatch::ByPosition,
                })
                .with_format("delta".to_string())
                .with_options(vec![("path".to_string(), raw_location.to_string())])
                .with_mode(WriteMode::Replace { error_if_absent });
            resolver
                .resolve_write_with_builder(empty_input(), builder, &mut PlanResolverState::new())
                .await?;
            assert_eq!(
                *sink.recorded.lock().unwrap(),
                Some((canonical_location.clone(), Some(canonical_location.clone())))
            );
        }

        // 2. RTAS with omitted LOCATION forwards existing canonical location and succeeds.
        *sink.recorded.lock().unwrap() = None;
        let builder = WritePlanBuilder::new()
            .with_target(WriteTarget::Table {
                table: table.clone(),
                column_match: WriteColumnMatch::ByPosition,
            })
            .with_format("delta".to_string())
            .with_mode(WriteMode::Replace {
                error_if_absent: true,
            });
        resolver
            .resolve_write_with_builder(empty_input(), builder, &mut PlanResolverState::new())
            .await?;
        assert_eq!(
            *sink.recorded.lock().unwrap(),
            Some((canonical_location.clone(), Some(canonical_location.clone())))
        );

        // 3. RTAS with a genuinely different LOCATION is rejected as relocation.
        let relocated = "s3://bucket/other_dir/t";
        let builder = WritePlanBuilder::new()
            .with_target(WriteTarget::Table {
                table: table.clone(),
                column_match: WriteColumnMatch::ByPosition,
            })
            .with_format("delta".to_string())
            .with_options(vec![("path".to_string(), relocated.to_string())])
            .with_mode(WriteMode::Replace {
                error_if_absent: true,
            });
        let err = resolver
            .resolve_write_with_builder(empty_input(), builder, &mut PlanResolverState::new())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("relocating"),
            "expected relocation rejection, got: {err}"
        );

        assert_eq!(
            *catalog.staged_locations.lock().unwrap(),
            vec![
                Some(raw_location.to_string()),
                Some(raw_location.to_string()),
                Some(canonical_location),
                Some(relocated.to_string()),
            ]
        );
        Ok(())
    }
}
