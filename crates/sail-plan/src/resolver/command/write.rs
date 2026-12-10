// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, TimeUnit};
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::expr::{FieldMetadata, Sort};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, Operator,
    Projection, ScalarUDF, cast, col, lit, when,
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
use sail_common::utils::string::{
    delta_col_eq, delta_col_key, spark_case_insensitive_name_eq, spark_case_insensitive_name_key,
};
use sail_common_datafusion::array::record_batch::{StructFieldMatchMode, WriteContainerAlignUdf};
use sail_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableSort, LakehouseExecutionContext, LakehouseOperation,
    TableAccessCleanupGuard, TableColumnStatus, TableKind, TableStatus, same_storage_location,
};
use sail_common_datafusion::column_features::{
    ColumnFeatures, ColumnFeaturesBuilder, SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY,
};
use sail_common_datafusion::datasource::{
    BucketBy, CatalogFileCommit, DataSourceRegistry, OptionLayer, SinkInfo, SinkMode, SourceInfo,
    TableDefinitionReplace, find_path_in_options, find_write_option, is_lakehouse_format,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    LakeSourceCreateTableColumn, apply_lake_source_metadata_to_table_status,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::rename::logical_plan::rename_logical_plan;
use sail_common_datafusion::rename::schema::rename_schema;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::session::job::AccessCleanupNode;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};
use sail_data_source::listing::catalog_commit::same_catalog_write_location;
use sail_data_source::listing::format_partition_scalar_value;
use sail_data_source::options::parsers::parse_bool;
use sail_data_source::{parse_absolute_directory_url, resolve_catalog_writer_url};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ntz_to_ltz, session_wall_clock,
};
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_logical_plan::barrier::BarrierNode;

use super::delta::{parse_delta_generation_expr, same_generated_column_field};
use super::{list_element_field, unwrap_encoded_field};
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::{PlanResolverState, ident_eq, ident_eq_ci};
use crate::shared_cte::exists_in_plan_or_cte_definitions;

struct ClassifiedTableInputColumns {
    provided: Vec<Option<Expr>>,
    extra_merge_columns: Vec<(FieldRef, Expr)>,
}

struct ExistingTableWrite<'a> {
    existing: &'a TableInfo,
    table: &'a spec::ObjectName,
    mode: &'a WriteMode,
    column_match: WriteColumnMatch,
    has_table_properties: bool,
}

struct ConcurrentCreateContext<'a> {
    manager: &'a CatalogManager,
    catalog_table: &'a [String],
    table: &'a spec::ObjectName,
    mode: &'a WriteMode,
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

pub(super) struct ResolvedTableInfo {
    pub(super) info: TableInfo,
    status: TableStatus,
    execution: Option<LakehouseExecutionContext>,
}

struct WriteInputRewriteSpec<'a> {
    column_match: WriteColumnMatch,
    info: &'a TableInfo,
    sql_insert: bool,
    options: &'a [OptionLayer],
    merge_schema: bool,
    is_data_source_target: bool,
}

#[derive(Clone, Copy)]
struct TableInputMatchConfig {
    sql_insert: bool,
    merge_schema: bool,
    case_sensitive: bool,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct WriteCastPolicy {
    pub(super) struct_match_by_name: bool,
    pub(super) allow_missing_struct_fields: bool,
    pub(super) allow_extra_struct_fields: bool,
    pub(super) allow_type_widening: bool,
    pub(super) is_delta_merge_schema: bool,
    pub(super) is_delta_data_source_write: bool,
    pub(super) uniform_iceberg: bool,
    pub(super) use_delta_locale_root: bool,
    pub(super) case_sensitive: bool,
}

impl WriteCastPolicy {
    fn field_name_eq(self, left: &str, right: &str) -> bool {
        if self.use_delta_locale_root {
            delta_col_eq(left, right)
        } else {
            ident_eq(left, right, self.case_sensitive)
        }
    }

    fn container_match_mode(self) -> StructFieldMatchMode {
        if self.struct_match_by_name {
            let allow_missing = self.allow_missing_struct_fields || self.allow_extra_struct_fields;
            if self.use_delta_locale_root {
                if allow_missing {
                    StructFieldMatchMode::CaseInsensitiveName
                } else {
                    StructFieldMatchMode::CaseInsensitiveNameStrict
                }
            } else if self.case_sensitive {
                if allow_missing {
                    StructFieldMatchMode::ExactName
                } else {
                    StructFieldMatchMode::ExactNameStrict
                }
            } else if allow_missing {
                StructFieldMatchMode::SparkCaseInsensitiveName
            } else {
                StructFieldMatchMode::SparkCaseInsensitiveNameStrict
            }
        } else if self.allow_extra_struct_fields {
            StructFieldMatchMode::PositionalPrefix
        } else {
            StructFieldMatchMode::Positional
        }
    }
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
    cluster_by: Option<Vec<spec::ObjectName>>,
    options: Vec<Vec<(String, String)>>,
    table_properties: Vec<(String, String)>,
    use_table_property_location: bool,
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
            cluster_by: None,
            options: vec![],
            table_properties: vec![],
            use_table_property_location: false,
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

    pub fn with_cluster_by(mut self, cluster_by: Option<Vec<spec::ObjectName>>) -> Self {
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

fn same_write_location(format: &str, left: &str, right: &str) -> PlanResult<bool> {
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
            identity_columns_to_track,
        } = builder;

        let Some(mode) = mode else {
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
            sql_insert,
            // The mode will be set later so the value here is just a placeholder.
            mode: SinkMode::ErrorIfExists,
            partition_by: partition_by.clone(),
            sort_order: self
                .resolve_sort_orders(sort_by.clone(), true, input.schema(), state)
                .await?,
            bucket_by: self.resolve_write_bucket_by(bucket_by.clone())?,
            cluster_by: cluster_by.clone(),
            options: options
                .into_iter()
                .map(|items| OptionLayer::OptionList { items })
                .collect(),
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
        let mut listing_static_values = vec![];
        let mut static_overwrite = false;
        let mut deferred_replace_table_json: Option<String> = None;
        let mut existing_delta_constraints_handled = false;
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
                let use_delta_locale_root =
                    write_format.eq_ignore_ascii_case("delta") && !sink_info.sql_insert;
                sink_info.partition_by = Self::resolve_partition_columns_against_schema(
                    sink_info.partition_by,
                    input_schema.as_ref(),
                    self.config.case_sensitive && !use_delta_locale_root,
                    use_delta_locale_root,
                )?;
                let mut ds_cond_schema = None;
                if !matches!(&mode, WriteMode::ErrorIfExists | WriteMode::IgnoreIfExists) {
                    let (rewritten_input, inferred_cond_schema, existing_detected) = self
                        .rewrite_data_source_delta_table_features(
                            input,
                            &write_format,
                            &mode,
                            &mut sink_info,
                            state,
                        )
                        .await?;
                    input = rewritten_input;
                    ds_cond_schema = inferred_cond_schema;
                    existing_delta_constraints_handled = existing_detected;
                }
                let schema_for_cond = matches!(mode, WriteMode::TruncateIf { .. })
                    .then(|| ds_cond_schema.as_ref().unwrap_or(input_schema.as_ref()));
                sink_info.mode = self
                    .resolve_write_mode(mode, schema_for_cond, state)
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
                let use_delta_locale_root = !sink_info.sql_insert;
                sink_info.partition_by = Self::resolve_partition_columns_against_schema(
                    sink_info.partition_by,
                    input_schema.as_ref(),
                    self.config.case_sensitive && !use_delta_locale_root,
                    use_delta_locale_root,
                )?;
                existing_delta_constraints_handled = !matches!(mode, WriteMode::Replace { .. });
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
                        self.resolve_write_mode(other, schema_for_cond, state)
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
                // `REPLACE TABLE ... AS SELECT` and DataFrameWriterV2 `replace` / `createOrReplace`
                // replace the table's definition together with its data; V1 `saveAsTable(overwrite)`
                // replaces only the data.
                let is_table_replace = matches!(mode, WriteMode::Replace { .. });
                let replace_table_metadata = info.is_some() && is_table_replace;
                let mut v1_delta_in_place_overwrite = false;
                let mut v1_delta_overwrite_schema = false;
                let mut v1_delta_dynamic_partition_overwrite = false;
                let mut v1_delta_has_ratified_commits = false;
                let mode = match mode {
                    WriteMode::SaveAsTableOverwrite { replace_where } => {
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
                            let overwrite_schema = Self::resolve_boolean_write_option(
                                &sink_info.options,
                                &["overwriteSchema", "overwrite_schema"],
                            )?
                            .unwrap_or(false);
                            let merge_schema = Self::resolve_boolean_write_option(
                                &sink_info.options,
                                &["mergeSchema", "merge_schema"],
                            )?
                            .unwrap_or(false);
                            if merge_schema && overwrite_schema && replace_where.is_none() {
                                return Err(PlanError::invalid(
                                    "Cannot specify both mergeSchema and overwriteSchema options",
                                ));
                            }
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
                                Some(predicate) => WriteMode::truncate_where(predicate)?,
                                None if !resolved.info.has_committed_storage_metadata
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
                    if let Some(info) = info.as_ref() {
                        if info.format.eq_ignore_ascii_case("delta") {
                            let merge_schema = Self::resolve_boolean_write_option(
                                &sink_info.options,
                                &["mergeSchema", "merge_schema"],
                            )?
                            .unwrap_or(false);
                            Some(Self::build_delta_replace_where_schema(
                                info,
                                input_schema.as_ref(),
                                merge_schema,
                            ))
                        } else {
                            Some(info.schema())
                        }
                    } else {
                        None
                    }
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
                if let Some(resolved) = resolved_info.as_ref().filter(|r| {
                    v1_delta_in_place_overwrite
                        && ((!r.info.has_committed_storage_metadata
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
                    let use_delta_locale_root =
                        write_format.eq_ignore_ascii_case("delta") && !sink_info.sql_insert;
                    let resolved_partitions = Self::resolve_partition_columns_against_schema(
                        partition_by,
                        input.schema().inner().as_ref(),
                        self.config.case_sensitive && !use_delta_locale_root,
                        use_delta_locale_root,
                    )?;
                    sink_info.partition_by = resolved_partitions;
                    if v1_delta_overwrite_schema {
                        existing_delta_constraints_handled = true;
                        input = self
                            .apply_retained_delta_check_constraints(
                                input,
                                &resolved.info.properties,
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
                    existing_delta_constraints_handled = true;
                    is_existing_catalog_table = info.catalog_table.is_some();
                    target_catalog_table = info.catalog_table.clone();
                    if !sink_info.partition_by.is_empty()
                        && info.format.eq_ignore_ascii_case("delta")
                    {
                        let use_delta_locale_root = !sink_info.sql_insert;
                        sink_info.partition_by = Self::resolve_partition_columns_against_schema(
                            sink_info.partition_by,
                            input.schema().inner().as_ref(),
                            self.config.case_sensitive && !use_delta_locale_root,
                            use_delta_locale_root,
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
                            self.config.case_sensitive,
                        )?;
                        if is_listing_table {
                            static_overwrite = matches!(mode, WriteMode::Truncate);
                            for field in &info.partition_by {
                                if let Some((_, value)) = static_values.iter().find(|(k, _)| {
                                    ident_eq(k, &field.column, self.config.case_sensitive)
                                }) {
                                    let column = info
                                        .columns
                                        .iter()
                                        .find(|col| {
                                            ident_eq(
                                                &col.name,
                                                &field.column,
                                                self.config.case_sensitive,
                                            )
                                        })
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
                                mode: &mode,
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
                    let uses_delta_in_place_replace = write_format.eq_ignore_ascii_case("delta")
                        && is_replace
                        && resolved_info.is_some()
                        && manager.has_lakehouse_capability(
                            &catalog_table,
                            LakehouseCapability::DeltaRatifiedCommits,
                        )?;
                    let table_location =
                        if let Some(location) = info.as_ref().and_then(|x| x.location.as_ref()) {
                            if !uses_delta_in_place_replace
                                && is_replace
                                && let Some(requested) = requested_location.as_deref()
                                && !same_write_location(&write_format, requested, location)?
                            {
                                return Err(PlanError::unsupported(
                                    "relocating an existing table during replacement",
                                ));
                            }
                            location.clone()
                        } else if let Some(requested) = requested_location.clone() {
                            requested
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
                    let is_delta = write_format.eq_ignore_ascii_case("delta");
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
                    let use_delta_locale_root = is_delta && !sink_info.sql_insert;
                    let partition_by = Self::resolve_partition_columns_against_schema(
                        partition_by,
                        input.schema().inner().as_ref(),
                        self.config.case_sensitive && !use_delta_locale_root,
                        use_delta_locale_root,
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
                    let data_source = self
                        .ctx
                        .extension::<DataSourceRegistry>()?
                        .get_data_source_if_registered(&write_format)?;
                    if let Some(data_source) = data_source.as_ref() {
                        data_source.validate_write_options(
                            &self.ctx.state(),
                            &sink_info.options,
                            is_replace,
                        )?;
                    }
                    let mut in_place_delta_replace = false;
                    if uses_delta_in_place_replace
                        && let Some(existing) = resolved_info.as_ref()
                        && let Some(existing_exec) = existing.execution.as_ref()
                    {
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
                                        execution: Box::new(existing_exec.clone()),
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
                    if !in_place_delta_replace {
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
                                            mode: &mode,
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
                                        existing_delta_constraints_handled = true;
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
                            sink_info.lakehouse_table = Some(
                                create_plan
                                    .table
                                    .execution
                                    .for_operation(LakehouseOperation::Write),
                            );
                            let is_iceberg_rest =
                                sink_info.lakehouse_table.as_ref().is_some_and(|binding| {
                                    matches!(
                                        binding.commit,
                                        sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit
                                    )
                                });
                            // Stage Iceberg replacements and credential-vending Iceberg REST CTAS
                            // before physical planning so authoritative server metadata, location,
                            // and vended storage credentials are available before write stages
                            // execute in both local and cluster modes. Skip CTAS staging when WAP or
                            // an explicit branch target is configured so `plan_iceberg_write`
                            // preserves `spark.wap.id`, `spark.wap.branch`, and branch validation.
                            let supports_staged_ctas =
                                if !is_replace && is_iceberg_rest && is_iceberg {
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
                                    || (is_iceberg_rest
                                        && create_options.bucket_by.is_none()
                                        && supports_staged_ctas
                                        && matches!(
                                            mode,
                                            WriteMode::ErrorIfExists
                                                | WriteMode::IgnoreIfExists
                                                | WriteMode::Append {
                                                    error_if_absent: false
                                                }
                                        )
                                        && sink_info.lakehouse_table.as_ref().is_some_and(
                                            |binding| {
                                                manager
                                                    .catalog_vended_credentials_enabled(
                                                        &binding.catalog_provider_id.0,
                                                    )
                                                    .unwrap_or(false)
                                                    && manager
                                                        .catalog_capabilities(
                                                            &binding.catalog_provider_id.0,
                                                        )
                                                        .ok()
                                                        .is_some_and(|capabilities| {
                                                            capabilities.contains(
                                                                &LakehouseCapability::CredentialVending,
                                                            ) && capabilities.contains(
                                                                &LakehouseCapability::CatalogManagedCreate,
                                                            )
                                                        })
                                            },
                                        )));
                            let mut existing_append = false;
                            if stage_iceberg_write {
                                let mut stage_options = create_options.clone();
                                if !is_replace {
                                    stage_options.mode = CreateTableMode::Create;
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
                                    Ok(None) if !is_replace => None,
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
                                                    mode: &mode,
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
                                                existing_delta_constraints_handled = true;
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
                                let registry = self.ctx.extension::<DataSourceRegistry>()?;
                                let defer_file_table_replace = create_mode.is_replace()
                                    && manager.tracks_file_partitions(&catalog_table)?
                                    && registry
                                        .get_data_source_if_registered(&write_format)?
                                        .is_some_and(|source| {
                                            source.supports_registered_partitions()
                                        });
                                if defer_file_table_replace {
                                    if let Some(existing) = info.as_ref() {
                                        let existing_supports_registered_partitions = registry
                                            .get_data_source_if_registered(&existing.format)?
                                            .is_some_and(|source| {
                                                source.supports_registered_partitions()
                                            });
                                        if !existing_supports_registered_partitions {
                                            return Err(PlanError::unsupported(format!(
                                                "replacing existing '{}' table with '{}' format",
                                                existing.format, write_format
                                            )));
                                        }
                                    }
                                    if info.is_none()
                                        && manager.get_view(&catalog_table).await.is_ok()
                                    {
                                        let name = catalog_table
                                            .last()
                                            .cloned()
                                            .unwrap_or_else(|| catalog_table.join("."));
                                        return Err(CatalogError::AlreadyExists(
                                            CatalogObject::View,
                                            name,
                                        )
                                        .into());
                                    }
                                    deferred_replace_table_json = Some(
                                        serde_json::to_string(&create_options).map_err(|e| {
                                            PlanError::internal(format!(
                                                "failed to serialize table replacement options: {e}"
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
                                    let command = CatalogCommand::CreateTable {
                                        table: catalog_table,
                                        options: create_options,
                                    };
                                    preconditions
                                        .push(Arc::new(self.resolve_catalog_command(command)?));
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

                sink_info.mode = if let Some(replacement) = table_replacement {
                    SinkMode::ReplaceTable(Box::new(replacement))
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
                    self.resolve_write_mode(mode, schema_for_cond.as_ref(), state)
                        .await?
                };
            }
        };
        input = self
            .rewrite_delta_check_constraints_from_options(
                input,
                &write_format,
                &sink_info,
                !existing_delta_constraints_handled,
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
                || deferred_replace_table_json.is_some()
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
                replace_table_json: deferred_replace_table_json,
                path_glob_filter: None,
            });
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
        let is_delta = existing.format.eq_ignore_ascii_case("delta");
        let is_iceberg = existing.format.eq_ignore_ascii_case("iceberg");
        let delta_merge_schema = is_delta
            && Self::resolve_boolean_write_option(
                &sink_info.options,
                &["mergeSchema", "merge_schema"],
            )?
            .unwrap_or(false);
        let delta_overwrite_schema = is_delta
            && Self::resolve_boolean_write_option(
                &sink_info.options,
                &["overwriteSchema", "overwrite_schema"],
            )?
            .unwrap_or(false)
            && !matches!(mode, WriteMode::TruncateIf { .. });
        if delta_merge_schema && delta_overwrite_schema {
            return Err(PlanError::invalid(
                "Cannot specify both mergeSchema and overwriteSchema options",
            ));
        }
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
        let conditional_delta_by_name = is_delta
            && matches!(mode, WriteMode::TruncateIf { .. })
            && matches!(&column_match, WriteColumnMatch::ByName);
        if !iceberg_merge_schema {
            sink_info
                .identity_columns_to_track
                .extend(self.omitted_identity_columns(
                    &input,
                    &column_match,
                    existing,
                    sink_info.sql_insert,
                    delta_merge_schema,
                )?);
            // Name alignment can fill omitted columns, but must not discard
            // unknown columns before Delta validates a conditional overwrite.
            let force_column_expressions = conditional_delta_by_name && !delta_merge_schema;
            input = self
                .rewrite_write_input_for_target(
                    input,
                    WriteInputRewriteSpec {
                        column_match,
                        info: existing,
                        sql_insert: sink_info.sql_insert,
                        options: &sink_info.options,
                        merge_schema: delta_merge_schema,
                        is_data_source_target: false,
                    },
                    force_column_expressions,
                    state,
                )
                .await?;
        }
        input = self
            .apply_delta_table_constraints(input, existing, delta_merge_schema, state)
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

    pub(super) async fn resolve_positional_write_input(
        &self,
        input: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let display_names = Self::get_field_names(input.schema(), state)?;
        let mut display_counts = HashMap::with_capacity(display_names.len());
        for name in &display_names {
            *display_counts.entry(name.as_str()).or_insert(0usize) += 1;
        }
        let kept_internal_ids: HashSet<&str> = input
            .schema()
            .fields()
            .iter()
            .zip(display_names.iter())
            .filter_map(|(field, display)| {
                (display_counts.get(display.as_str()).copied().unwrap_or(0) > 1)
                    .then_some(field.name().as_str())
            })
            .collect();
        let fields: Vec<String> = input
            .schema()
            .fields()
            .iter()
            .zip(display_names.iter())
            .map(|(field, display)| {
                if display_counts.get(display.as_str()).copied().unwrap_or(0) == 1
                    && !kept_internal_ids.contains(display.as_str())
                {
                    display.clone()
                } else {
                    field.name().clone()
                }
            })
            .collect();
        Ok(rename_logical_plan(input, &fields)?)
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
        let Some(existing_exec) = resolved.execution.as_ref() else {
            return Ok(());
        };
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
                        execution: Box::new(existing_exec.clone()),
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

    pub(super) async fn resolve_table_info_with_relation(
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
        if lookup.is_err()
            && allow_lake_relation
            && let [format_part, path_part] = table.parts()
            && super::row_level::is_sql_path_identifier(path_part.as_ref())
        {
            let registry = self.ctx.extension::<DataSourceRegistry>()?;
            if let Some(lake_source) =
                registry.get_lake_source_if_supported(format_part.as_ref())?
            {
                let raw_path = path_part.as_ref();
                let format = format_part.as_ref().to_ascii_lowercase();
                let source_info = SourceInfo {
                    paths: vec![raw_path.to_string()],
                    lakehouse_table: None,
                    schema: None,
                    constraints: Default::default(),
                    partition_by: vec![],
                    bucket_by: None,
                    sort_order: vec![],
                    options: vec![],
                    read_case_sensitive: self.config.case_sensitive,
                    snapshot_pins: state.existing_lake_snapshot_pins(),
                };
                let metadata = lake_source
                    .infer_metadata(&self.ctx.state(), source_info)
                    .await?;
                let mut default_values = HashMap::new();
                for field in metadata.schema.fields() {
                    if let Some(value) =
                        ColumnFeatures::from_field(field).current_default_value()?
                    {
                        default_values.insert(field.name().clone(), value);
                    }
                }
                let mut status = TableStatus {
                    catalog: None,
                    database: vec![],
                    name: raw_path.to_string(),
                    kind: TableKind::Table {
                        columns: vec![],
                        comment: None,
                        constraints: vec![],
                        location: Some(raw_path.to_string()),
                        format: format.clone(),
                        partition_by: vec![],
                        sort_by: vec![],
                        bucket_by: None,
                        properties: vec![],
                        is_external: true,
                    },
                    catalog_metadata: vec![],
                };
                apply_lake_source_metadata_to_table_status(
                    &mut status,
                    metadata,
                    format.eq_ignore_ascii_case("delta"),
                    self.config.case_sensitive,
                );
                let TableKind::Table {
                    columns,
                    partition_by,
                    properties,
                    ..
                } = &status.kind
                else {
                    return Err(PlanError::internal(
                        "unexpected table kind after lake path metadata refresh",
                    ));
                };
                return Ok(Some(ResolvedTableInfo {
                    info: TableInfo {
                        catalog_table: None,
                        lakehouse_table: None,
                        has_committed_storage_metadata: true,
                        columns: columns.clone(),
                        default_values,
                        location: Some(raw_path.to_string()),
                        format,
                        partition_by: partition_by.clone(),
                        sort_by: vec![],
                        bucket_by: None,
                        properties: properties.clone(),
                        write_options: vec![],
                    },
                    status,
                    execution: None,
                }));
            }
        }
        let (lookup, write_options) = match lookup {
            Ok(x) => (x, Vec::new()),
            Err(CatalogError::NotFound(_, _)) => {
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
                                        && !super::row_level::is_missing_lake_path_datafusion_error(
                                            &e,
                                        )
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
                        has_committed_storage_metadata,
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
                    execution: Some(lakehouse_table),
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
        &self,
        input: &LogicalPlan,
        column_match: &WriteColumnMatch,
        info: &TableInfo,
        sql_insert: bool,
        merge_schema: bool,
    ) -> PlanResult<Vec<String>> {
        if !info.columns.iter().any(|column| column.identity.is_some()) {
            return Ok(Vec::new());
        }
        let required_count = info
            .columns
            .iter()
            .filter(|column| !info.column_is_omittable(column, column_match))
            .count();
        let classified = Self::classify_input_to_table_columns(
            input,
            column_match,
            info,
            required_count,
            TableInputMatchConfig {
                sql_insert,
                merge_schema,
                case_sensitive: self.config.case_sensitive,
            },
            None,
        )?;
        Ok(info
            .columns
            .iter()
            .zip(classified.provided)
            .filter(|(column, value)| column.identity.is_some() && value.is_none())
            .map(|(column, _)| column.name.clone())
            .collect())
    }

    pub(super) async fn rewrite_write_input(
        &self,
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
        sql_insert: bool,
        options: &[OptionLayer],
        merge_schema: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        self.rewrite_write_input_for_target(
            input,
            WriteInputRewriteSpec {
                column_match,
                info,
                sql_insert,
                options,
                merge_schema,
                is_data_source_target: false,
            },
            false,
            state,
        )
        .await
    }

    pub(super) async fn rewrite_data_source_delta_write_input(
        &self,
        input: LogicalPlan,
        info: &TableInfo,
        sql_insert: bool,
        options: &[OptionLayer],
        merge_schema: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        self.rewrite_write_input_for_target(
            input,
            WriteInputRewriteSpec {
                column_match: WriteColumnMatch::ByName,
                info,
                sql_insert,
                options,
                merge_schema,
                is_data_source_target: true,
            },
            false,
            state,
        )
        .await
    }

    async fn rewrite_write_input_for_target(
        &self,
        input: LogicalPlan,
        spec: WriteInputRewriteSpec<'_>,
        force_column_expressions: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let info = spec.info;
        let is_delta = info.format.eq_ignore_ascii_case("delta");
        let is_iceberg = info.format.eq_ignore_ascii_case("iceberg");
        let has_column_expressions = info.columns.iter().any(|c| {
            c.generated_always_as.is_some() || info.has_column_default(c) || c.identity.is_some()
        });
        let has_default_values = Self::plan_has_default_column_value(&input)?;
        let requires_delta_not_null_metadata = is_delta && info.columns.iter().any(|c| !c.nullable);
        let missing_lakehouse_columns = input.schema().fields().len() < info.columns.len()
            && match &spec.column_match {
                WriteColumnMatch::ByName => is_iceberg || (is_delta && spec.is_data_source_target),
                WriteColumnMatch::ByColumns { .. } => is_iceberg || is_delta,
                WriteColumnMatch::ByPosition => false,
            };
        if force_column_expressions
            || spec.merge_schema
            || has_column_expressions
            || has_default_values
            || requires_delta_not_null_metadata
            || missing_lakehouse_columns
        {
            self.rewrite_write_input_with_column_expressions(input, spec, state)
                .await
        } else {
            self.rewrite_standard_write_input(input, spec)
        }
    }

    fn build_write_cast_policy(&self, spec: &WriteInputRewriteSpec<'_>) -> WriteCastPolicy {
        let is_delta = spec.info.format.eq_ignore_ascii_case("delta");
        let use_delta_locale_root = is_delta && !spec.sql_insert;
        let enable_type_widening =
            is_delta && delta_table_enables_type_widening(&spec.info.properties, spec.options);
        let uniform_iceberg =
            is_delta && delta_table_has_uniform_iceberg(&spec.info.properties, spec.options);
        let struct_match_by_name = matches!(spec.column_match, WriteColumnMatch::ByName);
        WriteCastPolicy {
            struct_match_by_name,
            allow_missing_struct_fields: (struct_match_by_name && !spec.sql_insert)
                || spec.merge_schema,
            allow_extra_struct_fields: spec.merge_schema,
            allow_type_widening: spec.merge_schema && enable_type_widening,
            is_delta_merge_schema: is_delta && spec.merge_schema,
            is_delta_data_source_write: is_delta
                && spec.is_data_source_target
                && !spec.sql_insert
                && !spec.merge_schema,
            uniform_iceberg,
            use_delta_locale_root,
            case_sensitive: self.config.case_sensitive && !use_delta_locale_root,
        }
    }

    pub(super) fn cast_to_field(
        &self,
        expr: Expr,
        target_field: &Field,
        schema: &DFSchema,
        policy: WriteCastPolicy,
    ) -> PlanResult<(Expr, Field)> {
        let (_, source_field) = expr.to_field(schema)?;
        self.cast_to_field_with_source(expr, source_field.as_ref(), target_field, schema, policy)
    }

    fn cast_to_field_with_source(
        &self,
        expr: Expr,
        source_field: &Field,
        target_field: &Field,
        schema: &DFSchema,
        policy: WriteCastPolicy,
    ) -> PlanResult<(Expr, Field)> {
        let src_is_variant = is_variant_storage_field(source_field)
            || is_marked_variant_storage_type(source_field.data_type());
        let dst_is_variant = is_variant_storage_field(target_field)
            || is_marked_variant_storage_type(target_field.data_type());

        match (src_is_variant, dst_is_variant) {
            (true, true) => {
                let carrier = nullable_query_field(target_field);
                if source_field.data_type() == carrier.data_type() {
                    return Ok((expr, carrier));
                }
                let tz = Some(self.config.session_timezone_label());
                let aligned = ScalarUDF::from(WriteContainerAlignUdf::new(
                    Arc::new(carrier.clone()),
                    policy.container_match_mode(),
                    tz,
                ))
                .call(vec![expr]);
                return Ok((aligned, carrier));
            }
            (false, true) if matches!(source_field.data_type(), DataType::Null) => {
                let carrier = nullable_query_field(target_field);
                return Ok((
                    lit(ScalarValue::try_new_null(carrier.data_type())?),
                    carrier,
                ));
            }
            (true, false) if matches!(target_field.data_type(), DataType::Null) => {
                if policy.allow_extra_struct_fields {
                    let evolved = nullable_query_field(source_field).with_name(target_field.name());
                    if source_field.data_type() == evolved.data_type() {
                        return Ok((expr, evolved));
                    }
                    let tz = Some(self.config.session_timezone_label());
                    let aligned = ScalarUDF::from(WriteContainerAlignUdf::new(
                        Arc::new(evolved.clone()),
                        policy.container_match_mode(),
                        tz,
                    ))
                    .call(vec![expr]);
                    return Ok((aligned, evolved));
                }
                return Err(PlanError::invalid(format!(
                    "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge incompatible data types 'VOID' and 'VARIANT' for field '{}'",
                    target_field.name()
                )));
            }
            (true, false) | (false, true) => {
                return Err(PlanError::invalid(format!(
                    "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{}` \"{}\" to \"{}\".",
                    target_field.name(),
                    source_field.data_type(),
                    target_field.data_type()
                )));
            }
            (false, false) => {}
        }

        if matches!(source_field.data_type(), DataType::Null) {
            let carrier = nullable_query_field(target_field);
            return Ok((
                lit(ScalarValue::try_new_null(carrier.data_type())?),
                carrier,
            ));
        }

        if matches!(target_field.data_type(), DataType::Null) {
            if policy.allow_extra_struct_fields {
                let carrier = nullable_query_field(source_field).with_name(target_field.name());
                if source_field.data_type() == carrier.data_type() {
                    return Ok((expr, carrier));
                }
                let tz = Some(self.config.session_timezone_label());
                let aligned = ScalarUDF::from(WriteContainerAlignUdf::new(
                    Arc::new(carrier.clone()),
                    StructFieldMatchMode::Positional,
                    tz,
                ))
                .call(vec![expr]);
                return Ok((aligned, carrier));
            }
            return Err(PlanError::invalid(format!(
                "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge incompatible data types 'VOID' and '{}' for field '{}'",
                source_field.data_type(),
                target_field.name()
            )));
        }

        if let Some(unwrapped_source) = unwrap_encoded_field(source_field)
            && !matches!(
                target_field.data_type(),
                DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
            )
        {
            let evolved_carrier =
                self.validate_and_evolve_nested_field(&unwrapped_source, target_field, policy)?;
            let tz = Some(self.config.session_timezone_label());
            let aligned = ScalarUDF::from(WriteContainerAlignUdf::new(
                Arc::new(evolved_carrier.clone()),
                policy.container_match_mode(),
                tz,
            ))
            .call(vec![expr]);
            return Ok((aligned, evolved_carrier));
        }

        if let DataType::Struct(target_fields) = target_field.data_type() {
            let DataType::Struct(source_fields) = source_field.data_type() else {
                return Err(PlanError::invalid(format!(
                    "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{}` \"{}\" to \"{}\".",
                    target_field.name(),
                    source_field.data_type(),
                    target_field.data_type()
                )));
            };
            if target_fields.is_empty()
                && (!policy.allow_extra_struct_fields || source_fields.is_empty())
            {
                if !policy.allow_extra_struct_fields && !source_fields.is_empty() {
                    return Err(PlanError::invalid(format!(
                        "Cannot write extra struct fields to `{}`",
                        target_field.name()
                    )));
                }
                let carrier = nullable_query_field(target_field);
                let tz = Some(self.config.session_timezone_label());
                let aligned = ScalarUDF::from(WriteContainerAlignUdf::new(
                    Arc::new(carrier.clone()),
                    policy.container_match_mode(),
                    tz,
                ))
                .call(vec![expr]);
                return Ok((aligned, carrier));
            }

            if (!policy.struct_match_by_name && has_duplicate_field_names(source_fields, policy))
                || sail_common_datafusion::uuid::contains_uuid(source_field)
            {
                let evolved_carrier =
                    self.validate_and_evolve_nested_field(source_field, target_field, policy)?;
                let tz = Some(self.config.session_timezone_label());
                let aligned = ScalarUDF::from(WriteContainerAlignUdf::new(
                    Arc::new(evolved_carrier.clone()),
                    policy.container_match_mode(),
                    tz,
                ))
                .call(vec![expr]);
                return Ok((aligned, evolved_carrier));
            }

            let mut child_exprs = Vec::new();
            let mut child_names = Vec::new();
            let mut evolved_children = Vec::new();

            if policy.struct_match_by_name {
                if !policy.allow_extra_struct_fields {
                    for src_child in source_fields {
                        if !target_fields
                            .iter()
                            .any(|t| policy.field_name_eq(src_child.name(), t.name()))
                        {
                            return Err(PlanError::invalid(format!(
                                "Cannot find struct field `{}` in target struct `{}`",
                                src_child.name(),
                                target_field.name()
                            )));
                        }
                    }
                }
                for target_child in target_fields {
                    let mut matches = source_fields.iter().filter(|src_child| {
                        policy.field_name_eq(src_child.name(), target_child.name())
                    });
                    let first = matches.next();
                    if matches.next().is_some() {
                        return Err(PlanError::invalid(format!(
                            "Ambiguous struct field `{}` in `{}`",
                            target_child.name(),
                            target_field.name()
                        )));
                    }
                    if let Some(src_child) = first {
                        let raw_child = expr.clone().field(src_child.name().clone());
                        let (aligned_child, evolved_child) = self.cast_to_field_with_source(
                            raw_child,
                            src_child.as_ref(),
                            target_child.as_ref(),
                            schema,
                            policy,
                        )?;
                        child_exprs.push(aligned_child);
                        child_names.push(target_child.name().clone());
                        evolved_children.push(Arc::new(
                            evolved_child
                                .with_name(target_child.name())
                                .with_nullable(true),
                        ));
                    } else if policy.allow_missing_struct_fields {
                        let carrier_child = nullable_query_field(target_child.as_ref());
                        child_exprs
                            .push(lit(ScalarValue::try_new_null(carrier_child.data_type())?));
                        child_names.push(target_child.name().clone());
                        evolved_children.push(Arc::new(carrier_child));
                    } else {
                        return Err(PlanError::invalid(format!(
                            "Cannot find data for output struct field `{}.{}`",
                            target_field.name(),
                            target_child.name()
                        )));
                    }
                }
                if policy.allow_extra_struct_fields {
                    for src_child in source_fields {
                        if !target_fields
                            .iter()
                            .any(|t| policy.field_name_eq(src_child.name(), t.name()))
                        {
                            if evolved_children.iter().any(|existing: &FieldRef| {
                                policy.field_name_eq(existing.name(), src_child.name())
                            }) {
                                return Err(PlanError::invalid(format!(
                                    "Ambiguous extra struct field `{}` in `{}`",
                                    src_child.name(),
                                    target_field.name()
                                )));
                            }
                            let carrier_extra = nullable_query_field(src_child.as_ref());
                            let raw_child = expr.clone().field(src_child.name().clone());
                            let (aligned_extra, evolved_extra) = self.cast_to_field_with_source(
                                raw_child,
                                src_child.as_ref(),
                                &carrier_extra,
                                schema,
                                policy,
                            )?;
                            child_exprs.push(aligned_extra);
                            child_names.push(src_child.name().clone());
                            evolved_children.push(Arc::new(evolved_extra.with_nullable(true)));
                        }
                    }
                }
            } else {
                if !policy.allow_extra_struct_fields && source_fields.len() != target_fields.len() {
                    return Err(PlanError::invalid(format!(
                        "Cannot cast struct `{}` with {} fields to target struct with {} fields",
                        target_field.name(),
                        source_fields.len(),
                        target_fields.len()
                    )));
                }
                let common_len = source_fields.len().min(target_fields.len());
                for (src_child, target_child) in source_fields
                    .iter()
                    .take(common_len)
                    .zip(target_fields.iter().take(common_len))
                {
                    let raw_child = expr.clone().field(src_child.name().clone());
                    let (aligned_child, evolved_child) = self.cast_to_field_with_source(
                        raw_child,
                        src_child.as_ref(),
                        target_child.as_ref(),
                        schema,
                        policy,
                    )?;
                    child_exprs.push(aligned_child);
                    child_names.push(target_child.name().clone());
                    evolved_children.push(Arc::new(
                        evolved_child
                            .with_name(target_child.name())
                            .with_nullable(true),
                    ));
                }
                if source_fields.len() < target_fields.len() {
                    for target_child in target_fields.iter().skip(common_len) {
                        let carrier_child = nullable_query_field(target_child.as_ref());
                        child_exprs
                            .push(lit(ScalarValue::try_new_null(carrier_child.data_type())?));
                        child_names.push(target_child.name().clone());
                        evolved_children.push(Arc::new(carrier_child));
                    }
                } else if source_fields.len() > target_fields.len() {
                    for src_child in source_fields.iter().skip(common_len) {
                        if evolved_children.iter().any(|existing: &FieldRef| {
                            policy.field_name_eq(existing.name(), src_child.name())
                        }) {
                            return Err(PlanError::invalid(format!(
                                "Ambiguous extra struct field `{}` in `{}`",
                                src_child.name(),
                                target_field.name()
                            )));
                        }
                        let carrier_extra = nullable_query_field(src_child.as_ref());
                        let raw_child = expr.clone().field(src_child.name().clone());
                        let (aligned_extra, evolved_extra) = self.cast_to_field_with_source(
                            raw_child,
                            src_child.as_ref(),
                            &carrier_extra,
                            schema,
                            policy,
                        )?;
                        child_exprs.push(aligned_extra);
                        child_names.push(src_child.name().clone());
                        evolved_children.push(Arc::new(evolved_extra.with_nullable(true)));
                    }
                }
            }

            let carrier_struct_type = DataType::Struct(evolved_children.into());
            let carrier_field = target_field
                .clone()
                .with_data_type(carrier_struct_type.clone())
                .with_nullable(true);
            let struct_expr = ScalarUDF::from(StructFromFields::new(child_names)).call(child_exprs);
            let struct_expr = cast(struct_expr, carrier_struct_type.clone());
            let wrapped = when(
                expr.is_null(),
                lit(ScalarValue::try_new_null(&carrier_struct_type)?),
            )
            .otherwise(struct_expr)?;
            return Ok((wrapped, carrier_field));
        }

        if is_write_container_type(target_field.data_type())
            || is_write_container_type(source_field.data_type())
        {
            let evolved_carrier =
                self.validate_and_evolve_nested_field(source_field, target_field, policy)?;
            let tz = Some(self.config.session_timezone_label());
            let aligned = ScalarUDF::from(WriteContainerAlignUdf::new(
                Arc::new(evolved_carrier.clone()),
                policy.container_match_mode(),
                tz,
            ))
            .call(vec![expr]);
            return Ok((aligned, evolved_carrier));
        }

        match classify_delta_leaf_type_decision(source_field, target_field, policy)? {
            DeltaLeafTypeDecision::PreserveSource => {
                let widened = target_field
                    .clone()
                    .with_data_type(source_field.data_type().clone())
                    .with_nullable(true);
                Ok((expr, widened))
            }
            DeltaLeafTypeDecision::CastToTarget => {
                if sail_common_datafusion::uuid::is_uuid_field(source_field)
                    && !sail_common_datafusion::uuid::contains_uuid(target_field)
                {
                    let carrier = nullable_query_field(target_field);
                    let aligned = ScalarUDF::from(WriteContainerAlignUdf::new(
                        Arc::new(carrier.clone()),
                        policy.container_match_mode(),
                        None,
                    ))
                    .call(vec![expr]);
                    return Ok((aligned, carrier));
                }
                let casted = self.cast_to_column(expr, target_field, schema)?;
                Ok((casted, target_field.clone()))
            }
        }
    }

    fn validate_and_evolve_nested_field(
        &self,
        source_field: &Field,
        target_field: &Field,
        policy: WriteCastPolicy,
    ) -> PlanResult<Field> {
        let src_is_variant = is_variant_storage_field(source_field)
            || is_marked_variant_storage_type(source_field.data_type());
        let dst_is_variant = is_variant_storage_field(target_field)
            || is_marked_variant_storage_type(target_field.data_type());

        match (src_is_variant, dst_is_variant) {
            (true, true) => {
                return Ok(
                    nullable_query_field(target_field).with_nullable(target_field.is_nullable())
                );
            }
            (false, true) if matches!(source_field.data_type(), DataType::Null) => {
                return Ok(
                    nullable_query_field(target_field).with_nullable(target_field.is_nullable())
                );
            }
            (true, false) if matches!(target_field.data_type(), DataType::Null) => {
                if policy.allow_extra_struct_fields {
                    return Ok(nullable_query_field(source_field).with_name(target_field.name()));
                }
                return Err(PlanError::invalid(format!(
                    "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge incompatible data types 'VOID' and 'VARIANT' for field '{}'",
                    target_field.name()
                )));
            }
            (true, false) | (false, true) => {
                return Err(PlanError::invalid(format!(
                    "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{}` \"{}\" to \"{}\".",
                    target_field.name(),
                    source_field.data_type(),
                    target_field.data_type()
                )));
            }
            (false, false) => {}
        }

        if matches!(source_field.data_type(), DataType::Null) {
            return Ok(nullable_query_field(target_field).with_nullable(target_field.is_nullable()));
        }

        if matches!(target_field.data_type(), DataType::Null) {
            if policy.allow_extra_struct_fields {
                return Ok(nullable_query_field(source_field).with_name(target_field.name()));
            }
            return Err(PlanError::invalid(format!(
                "[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge incompatible data types 'VOID' and '{}' for field '{}'",
                source_field.data_type(),
                target_field.name()
            )));
        }

        if let Some(unwrapped_source) = unwrap_encoded_field(source_field)
            && !matches!(
                target_field.data_type(),
                DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
            )
        {
            return self.validate_and_evolve_nested_field(&unwrapped_source, target_field, policy);
        }

        if let (Some(src_elem), Some(dst_elem)) = (
            list_element_field(source_field.data_type()),
            list_element_field(target_field.data_type()),
        ) {
            if !policy.is_delta_merge_schema
                && policy.is_delta_data_source_write
                && let DataType::FixedSizeList(_, dst_size) = target_field.data_type()
                && !matches!(
                    source_field.data_type(),
                    DataType::FixedSizeList(_, src_size) if src_size == dst_size
                )
            {
                return Err(PlanError::invalid(format!(
                    "Schema mismatch for field '{}': unsafe cast from {:?} to {:?}; incompatible types. Use mergeSchema=true to allow schema evolution.",
                    target_field.name(),
                    source_field.data_type(),
                    target_field.data_type()
                )));
            }
            let evolved_elem = Arc::new(
                self.validate_and_evolve_nested_field(src_elem, dst_elem, policy)?
                    .with_nullable(true),
            );
            let evolved_dt = if policy.is_delta_merge_schema {
                match (target_field.data_type(), source_field.data_type()) {
                    (DataType::LargeList(_), DataType::LargeList(_)) => {
                        DataType::LargeList(evolved_elem)
                    }
                    (DataType::ListView(_), DataType::ListView(_)) => {
                        DataType::ListView(evolved_elem)
                    }
                    (DataType::LargeListView(_), DataType::LargeListView(_)) => {
                        DataType::LargeListView(evolved_elem)
                    }
                    (DataType::FixedSizeList(_, t_len), DataType::FixedSizeList(_, i_len))
                        if t_len == i_len =>
                    {
                        DataType::FixedSizeList(evolved_elem, *t_len)
                    }
                    _ => DataType::List(evolved_elem),
                }
            } else {
                match target_field.data_type() {
                    DataType::List(_) => DataType::List(evolved_elem),
                    DataType::LargeList(_) => DataType::LargeList(evolved_elem),
                    DataType::FixedSizeList(_, size) => {
                        DataType::FixedSizeList(evolved_elem, *size)
                    }
                    DataType::ListView(_) => DataType::ListView(evolved_elem),
                    DataType::LargeListView(_) => DataType::LargeListView(evolved_elem),
                    other => other.clone(),
                }
            };
            return Ok(target_field.clone().with_data_type(evolved_dt));
        }

        if let (DataType::Map(src_entries, _), DataType::Map(dst_entries, sorted)) =
            (source_field.data_type(), target_field.data_type())
        {
            let (DataType::Struct(src_kv), DataType::Struct(dst_kv)) =
                (src_entries.data_type(), dst_entries.data_type())
            else {
                return Err(PlanError::invalid(format!(
                    "Invalid Map entries type on `{}`",
                    target_field.name()
                )));
            };
            let ([src_k, src_v], [dst_k, dst_v]) = (src_kv.as_ref(), dst_kv.as_ref()) else {
                return Err(PlanError::invalid(format!(
                    "Invalid Map entries arity on `{}`",
                    target_field.name()
                )));
            };
            let evolved_k = Arc::new(
                self.validate_and_evolve_nested_field(src_k.as_ref(), dst_k.as_ref(), policy)?
                    .with_name(dst_k.name())
                    .with_nullable(false),
            );
            let evolved_v = Arc::new(
                self.validate_and_evolve_nested_field(src_v.as_ref(), dst_v.as_ref(), policy)?
                    .with_name(dst_v.name())
                    .with_nullable(true),
            );
            let entries_field = Arc::new(
                dst_entries
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(vec![evolved_k, evolved_v].into()))
                    .with_nullable(false),
            );
            return Ok(target_field
                .clone()
                .with_data_type(DataType::Map(entries_field, *sorted)));
        }

        if let DataType::Dictionary(key_dt, val_dt) = target_field.data_type() {
            let synthetic_target = Field::new(target_field.name(), val_dt.as_ref().clone(), true)
                .with_metadata(target_field.metadata().clone());
            let evolved_val =
                self.validate_and_evolve_nested_field(source_field, &synthetic_target, policy)?;
            return Ok(target_field.clone().with_data_type(DataType::Dictionary(
                key_dt.clone(),
                Box::new(evolved_val.data_type().clone()),
            )));
        }

        if let DataType::RunEndEncoded(run_ends, values_field) = target_field.data_type() {
            let evolved_val =
                self.validate_and_evolve_nested_field(source_field, values_field.as_ref(), policy)?;
            return Ok(target_field.clone().with_data_type(DataType::RunEndEncoded(
                Arc::new(run_ends.as_ref().clone().with_nullable(false)),
                Arc::new(evolved_val.with_nullable(true)),
            )));
        }

        if let DataType::Struct(target_fields) = target_field.data_type() {
            let DataType::Struct(source_fields) = source_field.data_type() else {
                return Err(PlanError::invalid(format!(
                    "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{}` \"{}\" to \"{}\".",
                    target_field.name(),
                    source_field.data_type(),
                    target_field.data_type()
                )));
            };
            let mut evolved_children = Vec::new();
            if policy.struct_match_by_name {
                if !policy.allow_extra_struct_fields {
                    for src_child in source_fields {
                        if !target_fields
                            .iter()
                            .any(|t| policy.field_name_eq(src_child.name(), t.name()))
                        {
                            return Err(PlanError::invalid(format!(
                                "Cannot find struct field `{}` in target struct `{}`",
                                src_child.name(),
                                target_field.name()
                            )));
                        }
                    }
                }
                for target_child in target_fields {
                    let mut matches = source_fields.iter().filter(|src_child| {
                        policy.field_name_eq(src_child.name(), target_child.name())
                    });
                    let first = matches.next();
                    if matches.next().is_some() {
                        return Err(PlanError::invalid(format!(
                            "Ambiguous struct field `{}` in `{}`",
                            target_child.name(),
                            target_field.name()
                        )));
                    }
                    if let Some(src_child) = first {
                        let evolved = self.validate_and_evolve_nested_field(
                            src_child.as_ref(),
                            target_child.as_ref(),
                            policy,
                        )?;
                        evolved_children.push(Arc::new(
                            evolved.with_name(target_child.name()).with_nullable(true),
                        ));
                    } else if policy.allow_missing_struct_fields {
                        evolved_children
                            .push(Arc::new(nullable_query_field(target_child.as_ref())));
                    } else {
                        return Err(PlanError::invalid(format!(
                            "Cannot find data for output struct field `{}.{}`",
                            target_field.name(),
                            target_child.name()
                        )));
                    }
                }
                if policy.allow_extra_struct_fields {
                    for src_child in source_fields {
                        if !target_fields
                            .iter()
                            .any(|t| policy.field_name_eq(src_child.name(), t.name()))
                        {
                            if evolved_children.iter().any(|existing: &FieldRef| {
                                policy.field_name_eq(existing.name(), src_child.name())
                            }) {
                                return Err(PlanError::invalid(format!(
                                    "Ambiguous extra struct field `{}` in `{}`",
                                    src_child.name(),
                                    target_field.name()
                                )));
                            }
                            evolved_children
                                .push(Arc::new(nullable_query_field(src_child.as_ref())));
                        }
                    }
                }
            } else {
                if !policy.allow_extra_struct_fields && source_fields.len() != target_fields.len() {
                    return Err(PlanError::invalid(format!(
                        "Cannot cast struct `{}` with {} fields to target struct with {} fields",
                        target_field.name(),
                        source_fields.len(),
                        target_fields.len()
                    )));
                }
                let common_len = source_fields.len().min(target_fields.len());
                for (src_child, target_child) in source_fields
                    .iter()
                    .take(common_len)
                    .zip(target_fields.iter().take(common_len))
                {
                    let evolved = self.validate_and_evolve_nested_field(
                        src_child.as_ref(),
                        target_child.as_ref(),
                        policy,
                    )?;
                    evolved_children.push(Arc::new(
                        evolved.with_name(target_child.name()).with_nullable(true),
                    ));
                }
                if source_fields.len() < target_fields.len() {
                    for target_child in target_fields.iter().skip(common_len) {
                        evolved_children
                            .push(Arc::new(nullable_query_field(target_child.as_ref())));
                    }
                } else if source_fields.len() > target_fields.len() {
                    for src_child in source_fields.iter().skip(common_len) {
                        if evolved_children.iter().any(|existing: &FieldRef| {
                            policy.field_name_eq(existing.name(), src_child.name())
                        }) {
                            return Err(PlanError::invalid(format!(
                                "Ambiguous extra struct field `{}` in `{}`",
                                src_child.name(),
                                target_field.name()
                            )));
                        }
                        evolved_children.push(Arc::new(nullable_query_field(src_child.as_ref())));
                    }
                }
            }
            return Ok(target_field
                .clone()
                .with_data_type(DataType::Struct(evolved_children.into())));
        }

        if is_write_container_type(source_field.data_type())
            || is_write_container_type(target_field.data_type())
        {
            return Err(PlanError::invalid(format!(
                "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{}` \"{}\" to \"{}\".",
                target_field.name(),
                source_field.data_type(),
                target_field.data_type()
            )));
        }

        match classify_delta_leaf_type_decision(source_field, target_field, policy)? {
            DeltaLeafTypeDecision::PreserveSource => Ok(target_field
                .clone()
                .with_data_type(source_field.data_type().clone())),
            DeltaLeafTypeDecision::CastToTarget => {
                Ok(nullable_query_field(target_field).with_nullable(target_field.is_nullable()))
            }
        }
    }

    /// Casts a value to the type of its table column, interpreting session-local wall-clock
    /// conversions (`TIMESTAMP <-> TIMESTAMP_NTZ`, `DATE -> TIMESTAMP`, and `STRING -> TIMESTAMP`)
    /// in the session time zone rather than Arrow's UTC default.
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
            (DataType::Timestamp(_, None), DataType::Timestamp(TimeUnit::Microsecond, Some(_))) => {
                let localized =
                    cast_timestamp_ntz_to_ltz(expr, &self.config.session_timezone, false);
                if localized.get_type(schema)? == *data_type {
                    localized
                } else {
                    cast(localized, data_type.clone())
                }
            }
            (
                DataType::Date32 | DataType::Date64,
                DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
            ) => {
                let ntz = cast(expr, DataType::Timestamp(TimeUnit::Microsecond, None));
                let localized =
                    cast_timestamp_ntz_to_ltz(ntz, &self.config.session_timezone, false);
                if localized.get_type(schema)? == *data_type {
                    localized
                } else {
                    cast(localized, data_type.clone())
                }
            }
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Timestamp(TimeUnit::Microsecond, tz),
            ) => {
                let parsed = Arc::new(ScalarUDF::new_from_impl(Timestamp::try_new(
                    tz.as_ref()
                        .map(|_| Arc::clone(&self.config.session_timezone)),
                    self.config.ansi_mode,
                    false,
                )?))
                .call(vec![expr]);
                if parsed.get_type(schema)? == *data_type {
                    parsed
                } else {
                    cast(parsed, data_type.clone())
                }
            }
            _ => expr.cast_to(data_type, schema)?,
        })
    }

    /// Fast path for tables without column-level expressions (no generated columns,
    /// no defaults, no identity). Pure schema coercion with alias/cast.
    fn rewrite_standard_write_input(
        &self,
        input: LogicalPlan,
        spec: WriteInputRewriteSpec<'_>,
    ) -> PlanResult<LogicalPlan> {
        let policy = self.build_write_cast_policy(&spec);
        let WriteInputRewriteSpec {
            column_match, info, ..
        } = spec;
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
                        let (expr, evolved) =
                            self.cast_to_field(col(column), field, input.schema(), policy)?;
                        let expr = if field.is_nullable() || evolved.is_nullable() {
                            Self::make_nullable_if_needed(expr, input.schema())?
                        } else {
                            expr
                        };
                        Ok(alias_preserving_field_metadata(
                            expr,
                            field.name(),
                            &evolved,
                        ))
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
                            .filter(|f| policy.field_name_eq(f.name(), name))
                            .map(|f| {
                                let (expr, evolved) = self.cast_to_field(
                                    col(Column::from_name(f.name())),
                                    field,
                                    input.schema(),
                                    policy,
                                )?;
                                let expr = if field.is_nullable() || evolved.is_nullable() {
                                    Self::make_nullable_if_needed(expr, input.schema())?
                                } else {
                                    expr
                                };
                                Ok((expr, evolved))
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
                                .map(|(expr, evolved)| {
                                    alias_preserving_field_metadata(expr, name, &evolved)
                                })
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
                let mut name_to_input = Vec::with_capacity(columns.len());
                for (column, user_col) in input.schema().columns().into_iter().zip(columns.iter()) {
                    if name_to_input.iter().any(|(prev, _): &(&str, Column)| {
                        policy.field_name_eq(prev, user_col.as_ref())
                    }) {
                        return Err(PlanError::invalid(format!(
                            "column `{}` specified more than once in INSERT column list",
                            user_col.as_ref()
                        )));
                    }
                    name_to_input.push((user_col.as_ref(), column));
                }
                let expr = table_schema
                    .fields()
                    .iter()
                    .map(|field| {
                        let name = field.name();
                        let Some((_, input_col)) = name_to_input
                            .iter()
                            .find(|(u, _)| policy.field_name_eq(u, name))
                        else {
                            return Err(PlanError::invalid(format!(
                                "column not found for INSERT: {name}"
                            )));
                        };
                        let (expr, evolved) = self.cast_to_field(
                            col(input_col.clone()),
                            field,
                            input.schema(),
                            policy,
                        )?;
                        let expr = if field.is_nullable() || evolved.is_nullable() {
                            Self::make_nullable_if_needed(expr, input.schema())?
                        } else {
                            expr
                        };
                        Ok(alias_preserving_field_metadata(expr, name, &evolved))
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(LogicalPlanBuilder::new(input).project(expr)?.build()?)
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
        spec: WriteInputRewriteSpec<'_>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let policy = self.build_write_cast_policy(&spec);
        let WriteInputRewriteSpec {
            column_match,
            info,
            sql_insert,
            merge_schema,
            ..
        } = spec;
        let table_field_count = info.columns.len();
        let optional_count = info
            .columns
            .iter()
            .filter(|c| info.column_is_omittable(c, &column_match))
            .count();

        let required_count = table_field_count - optional_count;

        // Determine, for each table column, whether the user provided a value (`Some(expr)`
        // where `expr` is taken from the input plan) or not (`None`, generated cols only).
        // This produces a deterministic mapping regardless of the column-match strategy.
        let ClassifiedTableInputColumns {
            provided: provided_by_input,
            extra_merge_columns,
        } = Self::classify_input_to_table_columns(
            &input,
            &column_match,
            info,
            required_count,
            TableInputMatchConfig {
                sql_insert,
                merge_schema,
                case_sensitive: self.config.case_sensitive,
            },
            Some(state),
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
        let mut extra_field_ids: Vec<(FieldRef, String)> =
            Vec::with_capacity(extra_merge_columns.len());

        // Field IDs for user-provided values of generated columns — only used when the
        // user explicitly supplied a value, so the final projection can reach the value
        // via the intermediate plan to enforce the CHECK.
        let mut gen_check_field_ids: Vec<Option<String>> = vec![None; table_field_count];
        let mut evolved_col_fields: Vec<Field> = info.columns.iter().map(|c| c.field()).collect();

        // Build intermediate plan: one alias expression per non-generated/non-identity table column,
        // plus one extra alias per user-provided generated-column value.
        // Cast each expression to the target column type so that generation expressions
        // are resolved against correctly-typed values (e.g. INT -> BIGINT, string ->
        // timestamp) and the mismatch check compares type-compatible values.
        let mut intermediate_aliases: Vec<Expr> = Vec::new();
        for (idx, provided) in provided_by_input.iter().enumerate() {
            let col = info.columns.get(idx).ok_or_else(|| {
                PlanError::internal(format!("missing table column at index {idx}"))
            })?;
            let field_id = field_ids
                .get(idx)
                .ok_or_else(|| PlanError::internal(format!("missing field id at index {idx}")))?;
            if col.generated_always_as.is_some() {
                if let Some(user_expr) = provided {
                    let (_, user_field) = user_expr.to_field(input.schema())?;
                    if (policy.allow_type_widening || policy.is_delta_merge_schema)
                        && !matches!(user_field.data_type(), DataType::Null)
                        && !same_generated_column_field(&col.field(), user_field.as_ref())
                        && field_would_widen_delta_type(&col.field(), user_field.as_ref())
                    {
                        return Err(PlanError::invalid(format!(
                            "[DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH] Column `{}` is a generated column whose data type cannot diverge from its generation expression",
                            col.name
                        )));
                    }
                    let check_id = state.register_hidden_field_name(format!("{}__user", col.name));
                    let (cast_expr, evolved_field) = self.cast_to_field(
                        user_expr.clone(),
                        &col.field(),
                        input.schema(),
                        policy,
                    )?;
                    if let Some(slot) = evolved_col_fields.get_mut(idx) {
                        *slot = evolved_field;
                    }
                    intermediate_aliases.push(cast_expr.alias(check_id.clone()));
                    if let Some(slot) = gen_check_field_ids.get_mut(idx) {
                        *slot = Some(check_id);
                    }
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
                    intermediate_aliases.push(cast_expr.alias(field_id.clone()));
                }
                continue;
            }
            let input_expr = if let Some(input_expr) = provided {
                input_expr.clone()
            } else if info.column_is_omittable(col, &column_match) {
                default_input_exprs.get(idx).cloned().ok_or_else(|| {
                    PlanError::internal(format!("missing default expression at index {idx}"))
                })?
            } else {
                return Err(PlanError::invalid(format!(
                    "INSERT is missing value for non-generated column `{}`",
                    col.name
                )));
            };
            let (cast_expr, evolved_field) =
                self.cast_to_field(input_expr, &col.field(), input.schema(), policy)?;
            if let Some(slot) = evolved_col_fields.get_mut(idx) {
                *slot = evolved_field;
            }
            intermediate_aliases.push(cast_expr.alias(field_id.clone()));
        }
        for (extra_field, extra_expr) in &extra_merge_columns {
            let extra_id =
                state.register_hidden_field_name(format!("{}__extra", extra_field.name()));
            let (aligned_extra, evolved_extra) = self.cast_to_field(
                extra_expr.clone(),
                extra_field.as_ref(),
                input.schema(),
                policy,
            )?;
            intermediate_aliases.push(aligned_extra.alias(extra_id.clone()));
            extra_field_ids.push((Arc::new(evolved_extra), extra_id));
        }
        let intermediate = LogicalPlanBuilder::new(input)
            .project(intermediate_aliases)?
            .build()?;
        let identities = info
            .columns
            .iter()
            .zip(provided_by_input.iter())
            .zip(field_ids.iter())
            .filter_map(|((column, provided), field_id)| {
                column
                    .identity
                    .as_ref()
                    .filter(|_| provided.is_none())
                    .map(
                        |identity| sail_logical_plan::identity_generate::IdentityGenerateColumn {
                            output: field_id.clone(),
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
        let mut final_exprs: Vec<Expr> =
            Vec::with_capacity(info.columns.len() + extra_field_ids.len());
        for (idx, table_col) in info.columns.iter().enumerate() {
            let out_name = table_col.name.clone();
            let field = table_col.field();
            let field_id = field_ids
                .get(idx)
                .ok_or_else(|| PlanError::internal(format!("missing field id at index {idx}")))?;
            let carrier_gen_field = nullable_query_field(&field);
            let expr = if let Some(gen_expr_str) = table_col.generated_always_as.as_deref() {
                let gen_expr = gen_exprs.get(&table_col.name).cloned().ok_or_else(|| {
                    PlanError::internal(format!(
                        "expected resolved generation expression for `{}`",
                        table_col.name
                    ))
                })?;
                let gen_policy = WriteCastPolicy {
                    allow_type_widening: false,
                    is_delta_merge_schema: false,
                    is_delta_data_source_write: false,
                    ..policy
                };
                let (gen_expr_aligned, _) = self.cast_to_field(
                    gen_expr,
                    &carrier_gen_field,
                    &intermediate_schema,
                    gen_policy,
                )?;
                if let Some(check_id) = gen_check_field_ids.get(idx).and_then(Option::as_ref) {
                    // Explicit NULL is a supplied value, not an omitted column.
                    // Delta requires null-safe equality with the generation expression.
                    let user_value = col(Column::from_name(check_id));
                    let (user_value_cast, _) = self.cast_to_field(
                        user_value,
                        &carrier_gen_field,
                        &intermediate_schema,
                        gen_policy,
                    )?;
                    let check = Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(user_value_cast),
                        Operator::IsNotDistinctFrom,
                        Box::new(gen_expr_aligned.clone()),
                    ));
                    let err_msg = format!(
                        "[DELTA_GENERATED_COLUMNS_VALUE_MISMATCH] \
                         CHECK constraint for generated column `{}` \
                         (expression: {}) violated: user-provided value does not match.",
                        table_col.name, gen_expr_str
                    );
                    let raise = ScalarUDF::from(RaiseError::new()).call(vec![lit(err_msg)]);
                    when(check, gen_expr_aligned).otherwise(raise)?
                } else {
                    gen_expr_aligned
                }
            } else if table_col.identity.is_some() {
                col(Column::from_name(field_id)).cast_to(field.data_type(), &intermediate_schema)?
            } else {
                // Regular column: already aligned/evolved in `intermediate_aliases` via `cast_to_field`.
                col(Column::from_name(field_id))
            };
            let evolved_field = evolved_col_fields.get(idx).ok_or_else(|| {
                PlanError::internal(format!("missing evolved column field at index {idx}"))
            })?;
            let expr = if field.is_nullable() || evolved_field.is_nullable() {
                Self::make_nullable_if_needed(expr, &intermediate_schema)?
            } else {
                expr
            };
            let field_meta = Self::make_column_field_metadata(
                table_col,
                evolved_field,
                info.format.eq_ignore_ascii_case("delta") && !table_col.nullable,
            );
            let alias = if let Some(meta) = field_meta {
                expr.alias_with_metadata(out_name, Some(meta))
            } else {
                expr.alias(out_name)
            };
            final_exprs.push(alias);
        }
        for (extra_field, extra_id) in &extra_field_ids {
            let expr = col(Column::from_name(extra_id));
            let expr = Self::make_nullable_if_needed(expr, &intermediate_schema)?;
            final_exprs.push(alias_preserving_field_metadata(
                expr,
                extra_field.name(),
                extra_field.as_ref(),
            ));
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
        required_count: usize,
        match_cfg: TableInputMatchConfig,
        state: Option<&PlanResolverState>,
    ) -> PlanResult<ClassifiedTableInputColumns> {
        let input_field_count = input.schema().fields().len();
        let table_field_count = info.columns.len();
        let merge_schema = match_cfg.merge_schema;
        let use_delta_locale_root =
            info.format.eq_ignore_ascii_case("delta") && !match_cfg.sql_insert;
        let names_eq = |left: &str, right: &str| {
            if use_delta_locale_root {
                delta_col_eq(left, right)
            } else {
                ident_eq(left, right, match_cfg.case_sensitive)
            }
        };
        let input_cols = input.schema().columns();
        let mut out: Vec<Option<Expr>> = vec![None; table_field_count];
        let mut extras: Vec<(FieldRef, Expr)> = Vec::new();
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
                    for (slot, input_col) in out.iter_mut().zip(input_cols.iter()) {
                        *slot = Some(col(input_col.clone()));
                    }
                } else if merge_schema && input_field_count > table_field_count {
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
                    for (slot, input_col) in out
                        .iter_mut()
                        .zip(input_cols.iter().take(table_field_count))
                    {
                        *slot = Some(col(input_col.clone()));
                    }
                    for (field, input_col) in input
                        .schema()
                        .fields()
                        .iter()
                        .skip(table_field_count)
                        .zip(input_cols.iter().skip(table_field_count))
                    {
                        let evolved_name = state
                            .and_then(|s| s.get_field_info(field.name()).ok())
                            .map(|fi| fi.name())
                            .unwrap_or_else(|| field.name().as_str());
                        if info.columns.iter().any(|c| names_eq(&c.name, evolved_name))
                            || extras.iter().any(|(e, _)| names_eq(e.name(), evolved_name))
                        {
                            return Err(PlanError::invalid(format!(
                                "duplicate column in schema evolution: {evolved_name}"
                            )));
                        }
                        extras.push((
                            Arc::new(nullable_query_field(field.as_ref()).with_name(evolved_name)),
                            col(input_col.clone()),
                        ));
                    }
                } else if input_field_count == required_count
                    && !info.format.eq_ignore_ascii_case("iceberg")
                {
                    let mut required_idx = 0usize;
                    for (slot, table_col) in out.iter_mut().zip(info.columns.iter()) {
                        if info.column_is_omittable(table_col, column_match) {
                            continue;
                        }
                        if let Some(input_col) = input_cols.get(required_idx) {
                            *slot = Some(col(input_col.clone()));
                        }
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
                for (field, input_col) in input.schema().fields().iter().zip(input_cols.iter()) {
                    if !info
                        .columns
                        .iter()
                        .any(|column| names_eq(&column.name, field.name()))
                    {
                        if merge_schema {
                            if extras.iter().any(|(e, _)| names_eq(e.name(), field.name())) {
                                return Err(PlanError::invalid(format!(
                                    "ambiguous column for INSERT by name: {}",
                                    field.name()
                                )));
                            }
                            extras.push((
                                Arc::new(nullable_query_field(field.as_ref())),
                                col(input_col.clone()),
                            ));
                        } else {
                            return Err(PlanError::invalid(format!(
                                "column not found in target table: {}",
                                field.name()
                            )));
                        }
                    }
                }
                for (slot, table_col) in out.iter_mut().zip(info.columns.iter()) {
                    let mut matches = input
                        .schema()
                        .fields()
                        .iter()
                        .filter(|f| names_eq(f.name(), &table_col.name));
                    let first = matches.next();
                    if matches.next().is_some() {
                        return Err(PlanError::invalid(format!(
                            "ambiguous column for INSERT by name: {}",
                            table_col.name
                        )));
                    }
                    if let Some(f) = first {
                        *slot = Some(col(Column::from_name(f.name())));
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
                for (input_col, user_col) in input_cols.iter().zip(columns.iter()) {
                    let Some((pos, table_col)) = info
                        .columns
                        .iter()
                        .enumerate()
                        .find(|(_, c)| names_eq(&c.name, user_col.as_ref()))
                    else {
                        return Err(PlanError::invalid(format!(
                            "column not found in target table: {}",
                            user_col.as_ref()
                        )));
                    };
                    let slot = out.get_mut(pos).ok_or_else(|| {
                        PlanError::internal(format!("missing output slot at index {pos}"))
                    })?;
                    if slot.is_some() {
                        return Err(PlanError::invalid(format!(
                            "column `{}` specified more than once in INSERT column list",
                            user_col.as_ref()
                        )));
                    }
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
                    *slot = Some(col(input_col.clone()));
                }
                for table_col in &info.columns {
                    if !info.column_is_omittable(table_col, column_match)
                        && !columns
                            .iter()
                            .any(|name| names_eq(name.as_ref(), &table_col.name))
                    {
                        return Err(PlanError::invalid(format!(
                            "INSERT is missing value for non-generated column `{}`",
                            table_col.name
                        )));
                    }
                }
            }
        }
        Ok(ClassifiedTableInputColumns {
            provided: out,
            extra_merge_columns: extras,
        })
    }

    async fn resolve_default_input_expressions(
        &self,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Expr>> {
        let is_delta = info.format.eq_ignore_ascii_case("delta");
        let empty_schema = Arc::new(DFSchema::empty());
        let mut out = Vec::with_capacity(info.columns.len());
        for column in &info.columns {
            let expr = if let Some((_, value)) = info.default_values.iter().find(|(k, _)| {
                if is_delta {
                    delta_col_eq(k, &column.name)
                } else {
                    ident_eq(k, &column.name, self.config.case_sensitive)
                }
            }) {
                lit(value.clone())
            } else if let Some(default) = column.default.as_deref() {
                self.resolve_column_default_expression(default, &empty_schema, state)
                    .await?
            } else {
                lit(ScalarValue::try_new_null(
                    nullable_query_field(&column.field()).data_type(),
                )?)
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
                                    let Some(default_expr) = default_input_exprs.get(target_idx)
                                    else {
                                        return Err(PlanError::invalid(
                                            "DEFAULT could not be matched to a target column",
                                        ));
                                    };
                                    Ok(default_expr.clone())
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

    fn make_nullable_if_needed(expr: Expr, schema: &DFSchema) -> PlanResult<Expr> {
        if !expr.nullable(schema)? {
            let data_type = expr.get_type(schema)?;
            let null = lit(ScalarValue::try_new_null(&data_type)?);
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
        evolved_field: &Field,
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
        let mut metadata = evolved_field.metadata().clone();
        metadata.extend(builder.build());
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
        use_delta_locale_root: bool,
    ) -> PlanResult<Vec<CatalogPartitionField>> {
        let names_match = |left: &str, right: &str| {
            if use_delta_locale_root {
                delta_col_eq(left, right)
            } else if case_sensitive {
                left == right
            } else {
                spark_case_insensitive_name_eq(left, right)
            }
        };
        let mut resolved_fields = Vec::with_capacity(partition_by.len());
        let mut seen: Vec<(String, Option<PartitionTransform>)> =
            Vec::with_capacity(partition_by.len());
        for mut field in partition_by {
            if case_sensitive && !use_delta_locale_root {
                if let Some(col) = schema.fields().iter().find(|f| f.name() == &field.column) {
                    field.column = col.name().clone();
                }
            } else {
                let mut matches = schema
                    .fields()
                    .iter()
                    .filter(|f| names_match(f.name(), &field.column));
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
                _ => PartitionTransform::Hour,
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

pub(super) struct TableInfo {
    pub(super) catalog_table: Option<Vec<String>>,
    pub(super) lakehouse_table: Option<LakehouseExecutionContext>,
    pub(super) has_committed_storage_metadata: bool,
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
        let is_delta = self.format.eq_ignore_ascii_case("delta");
        column.default.is_some()
            || self.default_values.keys().any(|k| {
                if is_delta {
                    delta_col_eq(k, &column.name)
                } else {
                    ident_eq_ci(k, &column.name)
                }
            })
    }

    pub(super) fn column_is_omittable(
        &self,
        column: &TableColumnStatus,
        column_match: &WriteColumnMatch,
    ) -> bool {
        let is_delta = self.format.eq_ignore_ascii_case("delta");
        let is_iceberg = self.format.eq_ignore_ascii_case("iceberg");
        column.generated_always_as.is_some()
            || self.has_column_default(column)
            || column.identity.is_some()
            || ((is_iceberg || is_delta)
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

    pub(super) fn is_empty_or_equivalent_partitioning(
        &self,
        partition_by: &[CatalogPartitionField],
        case_sensitive: bool,
    ) -> bool {
        let is_delta = self.format.eq_ignore_ascii_case("delta");
        partition_by.is_empty()
            || (partition_by.len() == self.partition_by.len()
                && partition_by
                    .iter()
                    .zip(self.partition_by.iter())
                    .all(|(a, b)| Self::partition_fields_match(a, b, case_sensitive, is_delta)))
    }

    fn partition_fields_match(
        a: &CatalogPartitionField,
        b: &CatalogPartitionField,
        case_sensitive: bool,
        is_delta: bool,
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
        } else if is_delta {
            delta_col_eq(&a.column, &b.column)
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
                        .all(|(a, b)| ident_eq_ci(a, b))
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
                        ident_eq_ci(name, &b.column) && *asc == b.ascending
                    })
            }
        };
        bucket_by_match && sort_by_match
    }
}

fn alias_preserving_field_metadata(expr: Expr, name: &str, field: &Field) -> Expr {
    if field.metadata().is_empty() {
        expr.alias(name)
    } else {
        expr.alias_with_metadata(name, Some(FieldMetadata::from(field.metadata().clone())))
    }
}

fn is_write_container_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
            | DataType::Dictionary(_, _)
            | DataType::RunEndEncoded(_, _)
    )
}

fn has_duplicate_field_names(
    fields: &datafusion::arrow::datatypes::Fields,
    policy: WriteCastPolicy,
) -> bool {
    let mut seen = HashSet::with_capacity(fields.len());
    for field in fields {
        let key = if policy.use_delta_locale_root {
            delta_col_key(field.name())
        } else if policy.case_sensitive {
            field.name().clone()
        } else {
            spark_case_insensitive_name_key(field.name())
        };
        if !seen.insert(key) {
            return true;
        }
    }
    false
}

fn find_last_delta_property<'a>(
    properties: &'a [(String, String)],
    options: &'a [OptionLayer],
    key: &str,
) -> Option<&'a str> {
    for layer in options.iter().rev() {
        if let OptionLayer::TablePropertyList { items } = layer {
            for (k, v) in items.iter().rev() {
                if k.eq_ignore_ascii_case(key) {
                    return Some(v.as_str());
                }
            }
        }
    }
    for (k, v) in properties.iter().rev() {
        if k.eq_ignore_ascii_case(key) {
            return Some(v.as_str());
        }
    }
    None
}

fn delta_table_enables_type_widening(
    properties: &[(String, String)],
    options: &[OptionLayer],
) -> bool {
    find_last_delta_property(properties, options, "delta.enableTypeWidening")
        .is_some_and(|val| val.trim().eq_ignore_ascii_case("true"))
}

fn delta_table_has_uniform_iceberg(
    properties: &[(String, String)],
    options: &[OptionLayer],
) -> bool {
    let uniform_enabled =
        find_last_delta_property(properties, options, "delta.universalFormat.enabledFormats")
            .is_some_and(|val| {
                val.split(',')
                    .any(|fmt| fmt.trim().eq_ignore_ascii_case("iceberg"))
            });
    let compat_v1 = find_last_delta_property(properties, options, "delta.enableIcebergCompatV1")
        .is_some_and(|val| val.trim().eq_ignore_ascii_case("true"));
    let compat_v2 = find_last_delta_property(properties, options, "delta.enableIcebergCompatV2")
        .is_some_and(|val| val.trim().eq_ignore_ascii_case("true"));
    uniform_enabled || compat_v1 || compat_v2
}

fn normalize_delta_widening_atomic(data_type: &DataType) -> DataType {
    match data_type {
        DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::Date64 => DataType::Date32,
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => DataType::Decimal128(*p, *s),
        DataType::Timestamp(_, None) => DataType::Timestamp(TimeUnit::Microsecond, None),
        other => other.clone(),
    }
}

fn integral_widening_rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 => Some(3),
        DataType::Int64 => Some(4),
        _ => None,
    }
}

fn should_preserve_widened_delta_type(
    table_type: &DataType,
    input_type: &DataType,
    uniform_iceberg: bool,
) -> bool {
    let from = normalize_delta_widening_atomic(table_type);
    let to = normalize_delta_widening_atomic(input_type);
    if from == to {
        return false;
    }
    match (&from, &to) {
        (f, t)
            if integral_widening_rank(f)
                .zip(integral_widening_rank(t))
                .is_some_and(|(a, b)| a < b) =>
        {
            if uniform_iceberg {
                matches!((f, t), (DataType::Int32, DataType::Int64))
            } else {
                true
            }
        }
        (DataType::Float32, DataType::Float64) => true,
        (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Float64) => !uniform_iceberg,
        (DataType::Date32, DataType::Timestamp(TimeUnit::Microsecond, None)) => !uniform_iceberg,
        (DataType::Decimal128(fp, fs), DataType::Decimal128(tp, ts)) => {
            let p_diff = i16::from(*tp) - i16::from(*fp);
            let s_diff = i16::from(*ts) - i16::from(*fs);
            if uniform_iceberg {
                s_diff == 0 && p_diff > 0
            } else {
                p_diff >= s_diff && s_diff >= 0 && (*tp > *fp || *ts > *fs)
            }
        }
        (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Decimal128(tp, ts)) => {
            !uniform_iceberg && *ts >= 0 && (i16::from(*tp) - i16::from(*ts)) >= 10
        }
        (DataType::Int64, DataType::Decimal128(tp, ts)) => {
            !uniform_iceberg && *ts >= 0 && (i16::from(*tp) - i16::from(*ts)) >= 20
        }
        _ => false,
    }
}

fn field_would_widen_delta_type(table_field: &Field, input_field: &Field) -> bool {
    if let Some(unwrapped) = unwrap_encoded_field(table_field) {
        return field_would_widen_delta_type(&unwrapped, input_field);
    }
    if let Some(unwrapped) = unwrap_encoded_field(input_field) {
        return field_would_widen_delta_type(table_field, &unwrapped);
    }
    if is_variant_storage_field(table_field) || is_variant_storage_field(input_field) {
        return is_variant_storage_field(table_field) != is_variant_storage_field(input_field);
    }
    if let (Some(tf), Some(inf)) = (
        list_element_field(table_field.data_type()),
        list_element_field(input_field.data_type()),
    ) {
        return field_would_widen_delta_type(tf, inf);
    }
    match (table_field.data_type(), input_field.data_type()) {
        (DataType::Struct(tf), DataType::Struct(inf)) => {
            tf.len() != inf.len()
                || tf.iter().any(|t_child| {
                    inf.iter()
                        .find(|i_child| delta_col_eq(i_child.name(), t_child.name()))
                        .is_none_or(|i_child| {
                            field_would_widen_delta_type(t_child.as_ref(), i_child.as_ref())
                        })
                })
        }
        (DataType::Map(te, _), DataType::Map(ie, _)) => {
            let (DataType::Struct(tkv), DataType::Struct(ikv)) = (te.data_type(), ie.data_type())
            else {
                return true;
            };
            let ([tk, tv], [ik, iv]) = (tkv.as_ref(), ikv.as_ref()) else {
                return true;
            };
            field_would_widen_delta_type(tk.as_ref(), ik.as_ref())
                || field_would_widen_delta_type(tv.as_ref(), iv.as_ref())
        }
        (t_dt, i_dt) => should_preserve_widened_delta_type(t_dt, i_dt, false),
    }
}

enum DeltaLeafTypeDecision {
    CastToTarget,
    PreserveSource,
}

fn delta_decimal_precision_scale(dt: &DataType) -> Option<(u8, i8)> {
    match dt {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}

fn delta_decimal_widening_supported(
    from_precision: u8,
    from_scale: i8,
    to_precision: u8,
    to_scale: i8,
) -> bool {
    let precision_diff = i16::from(to_precision) - i16::from(from_precision);
    let scale_diff = i16::from(to_scale) - i16::from(from_scale);
    precision_diff >= scale_diff && scale_diff >= 0
}

fn is_safe_delta_merge_to_target(source_field: &Field, target_field: &Field) -> bool {
    let from_dt = source_field.data_type();
    let to_dt = target_field.data_type();
    if from_dt == to_dt {
        return true;
    }
    if sail_common_datafusion::uuid::is_uuid_field(source_field)
        && matches!(
            to_dt,
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(16)
        )
    {
        return true;
    }
    if sail_common_datafusion::uuid::contains_uuid(target_field)
        && matches!(
            from_dt,
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(16)
        )
    {
        return true;
    }
    if let (Some((fp, fs)), Some((tp, ts))) = (
        delta_decimal_precision_scale(from_dt),
        delta_decimal_precision_scale(to_dt),
    ) {
        return delta_decimal_widening_supported(fp, fs, tp, ts);
    }
    match (from_dt, to_dt) {
        (DataType::Int8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::Int16, DataType::Int32 | DataType::Int64)
        | (DataType::Int32, DataType::Int64) => true,
        (
            DataType::UInt8,
            DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64,
        )
        | (
            DataType::UInt16,
            DataType::UInt32 | DataType::UInt64 | DataType::Int32 | DataType::Int64,
        )
        | (DataType::UInt32, DataType::UInt64 | DataType::Int64) => true,
        (
            DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16,
            DataType::Float32 | DataType::Float64,
        )
        | (DataType::Int32 | DataType::UInt32, DataType::Float64)
        | (DataType::Float16, DataType::Float32 | DataType::Float64)
        | (DataType::Float32, DataType::Float64) => true,
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        (
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
        ) => true,
        (DataType::Date32 | DataType::Date64, DataType::Date32 | DataType::Date64)
        | (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, None)) => true,
        (DataType::Timestamp(_, from_tz), DataType::Timestamp(_, to_tz)) => {
            from_tz.is_some() == to_tz.is_some()
        }
        (from_dt, to_dt) => {
            let Some((to_precision, to_scale)) = delta_decimal_precision_scale(to_dt) else {
                return false;
            };
            let max_digits = match from_dt {
                DataType::Int8 | DataType::UInt8 => Some(3i16),
                DataType::Int16 | DataType::UInt16 => Some(5i16),
                DataType::Int32 | DataType::UInt32 => Some(10i16),
                DataType::Int64 => Some(19i16),
                DataType::UInt64 => Some(20i16),
                _ => None,
            };
            max_digits.is_some_and(|digits| {
                to_scale >= 0 && i16::from(to_precision) - i16::from(to_scale) >= digits
            })
        }
    }
}

fn classify_delta_leaf_type_decision(
    source_field: &Field,
    target_field: &Field,
    policy: WriteCastPolicy,
) -> PlanResult<DeltaLeafTypeDecision> {
    if policy.is_delta_merge_schema {
        if is_safe_delta_merge_to_target(source_field, target_field) {
            return Ok(DeltaLeafTypeDecision::CastToTarget);
        }
        if should_preserve_widened_delta_type(
            target_field.data_type(),
            source_field.data_type(),
            false,
        ) || is_safe_delta_merge_to_target(target_field, source_field)
        {
            return Ok(DeltaLeafTypeDecision::PreserveSource);
        }
        if delta_decimal_precision_scale(source_field.data_type()).is_some()
            && delta_decimal_precision_scale(target_field.data_type()).is_some()
        {
            return Err(PlanError::invalid(format!(
                "Schema evolution failed: cannot merge field '{}' from {} to {} due to decimal precision/scale mismatch.",
                target_field.name(),
                source_field.data_type(),
                target_field.data_type()
            )));
        }
        return Err(PlanError::invalid(format!(
            "Schema evolution failed: incompatible types for field '{}'. Cannot merge from {:?} to {:?}.",
            target_field.name(),
            target_field.data_type(),
            source_field.data_type()
        )));
    }
    if policy.is_delta_data_source_write {
        let is_cross_timestamp_direct_cast = matches!(
            (source_field.data_type(), target_field.data_type()),
            (DataType::Timestamp(_, _), DataType::Timestamp(_, _))
        );
        if is_safe_delta_merge_to_target(source_field, target_field)
            || is_cross_timestamp_direct_cast
        {
            return Ok(DeltaLeafTypeDecision::CastToTarget);
        }
        if delta_decimal_precision_scale(source_field.data_type()).is_some()
            && delta_decimal_precision_scale(target_field.data_type()).is_some()
        {
            return Err(PlanError::invalid(format!(
                "Schema mismatch for field '{}': unsafe decimal precision/scale cast from {} to {}. Use mergeSchema=true to allow schema evolution.",
                target_field.name(),
                source_field.data_type(),
                target_field.data_type()
            )));
        }
        return Err(PlanError::invalid(format!(
            "Schema mismatch for field '{}': unsafe cast from {:?} to {:?}; incompatible types. Use mergeSchema=true to allow schema evolution.",
            target_field.name(),
            source_field.data_type(),
            target_field.data_type()
        )));
    }
    if policy.allow_type_widening
        && should_preserve_widened_delta_type(
            target_field.data_type(),
            source_field.data_type(),
            policy.uniform_iceberg,
        )
    {
        return Ok(DeltaLeafTypeDecision::PreserveSource);
    }
    Ok(DeltaLeafTypeDecision::CastToTarget)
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
}
