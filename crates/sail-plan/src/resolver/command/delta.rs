// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions::expr_fn::{character_length, concat, isnan, lpad, right, to_hex, trunc};
use datafusion::functions::regex::expr_fn::regexp_replace;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::expr::{FieldMetadata, HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{
    EmptyRelation, Expr, ExprSchemable, Extension, HigherOrderUDF, LogicalPlan, LogicalPlanBuilder,
    ScalarUDF, bitwise_shift_left, bitwise_shift_right, cast, col, lit, try_cast, when,
};
use sail_catalog::command::CatalogCommand;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::AlterTableOptions;
use sail_common::spec::{self, SPARK_METADATA_JSON_KEY};
use sail_common::utils::datetime::MICROS_PER_SECOND;
use sail_common::utils::hive_partition::{
    DEFAULT_PARTITION_NAME, escape_path_name, get_partition_value_string,
};
use sail_common::utils::string::{spark_case_insensitive_name_eq, spark_case_insensitive_name_key};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseOperation, TableColumnStatus, TableKind, TableStatus,
};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, SinkInfo, SourceInfo, find_path_in_options, find_write_option,
    is_lakehouse_format,
};
use sail_common_datafusion::error::WriteValidationError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSource;
use sail_common_datafusion::rename::schema::rename_schema;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_data_source::listing::format_partition_scalar_value;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from::MapFromEntries;
use sail_function::scalar::math::unhex::UnHex;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_logical_plan::barrier::BarrierNode;
use sail_logical_plan::check_constraints::{
    DeltaCheckConstraintExpr, DeltaConstraintViolation, apply_delta_check_constraint_filter,
};
use url::Url;

use super::insert::StaticPartitionOperation;
use super::merge::merge_disambiguate_unqualified_plan_ids;
use super::row_level::is_missing_lake_path_error;
use super::write::{TableInfo, WriteColumnMatch, WriteMode};
use crate::config::{MapKeyDedupPolicy, StoreAssignmentPolicy};
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::cast::cast_struct_positionally;
use crate::resolver::state::PlanResolverState;

mod checks;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum DeltaColumnAlignment {
    Layout,
    Assignment,
    Expression,
}

const DELTA_FORMAT: &str = "delta";
const DELTA_CHECK_CONSTRAINT_PREFIX: &str = "delta.constraints.";
const DELTA_INVARIANTS_METADATA_KEY: &str = "delta.invariants";

#[derive(Clone, Debug)]
struct DeltaCheckConstraint {
    name: String,
    expression: String,
    violation: DeltaConstraintViolation,
}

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

    async fn resolve_delta_show_partitions(
        &self,
        table: spec::ObjectName,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        // Read the partition spec and the visible rows from the same Delta snapshot.
        state.lake_snapshot_pins();
        let target = self
            .resolve_lakehouse_target(&table, LakehouseOperation::Read, state)
            .await?;
        if !is_delta_format(&target.format) {
            return Err(PlanError::unsupported(
                "SHOW PARTITIONS requires a Delta table",
            ));
        }
        if target.partition_by.is_empty() {
            return Err(PlanError::analysis(format!(
                "[DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_TABLE] SHOW PARTITIONS is not allowed on a table that is not partitioned: {}",
                target.table_name.join(".")
            )));
        }
        let scan = self.resolve_row_level_table_plan(table, state).await?;
        let schema = scan.schema().clone();
        let names = Self::get_field_names(&schema, state)?;
        let partition_fields = target
            .partition_by
            .iter()
            .map(|name| {
                let index = names.iter().position(|n| n == name).ok_or_else(|| {
                    PlanError::invalid(format!("Unknown partition column `{name}`"))
                })?;
                Ok((name, schema.field(index)))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let mut builder = LogicalPlanBuilder::from(scan);
        let mut seen = std::collections::HashSet::new();
        for (name, value) in partition {
            let name = String::from(name);
            let Some((_, field)) = partition_fields.iter().find(|(key, _)| *key == &name) else {
                return Err(PlanError::analysis(format!(
                    "[DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN] Non-partitioning column(s) [{name}] are specified for SHOW PARTITIONS"
                )));
            };
            if !seen.insert(name.clone()) {
                return Err(PlanError::analysis(format!(
                    "[DUPLICATE_KEY] Duplicate partition column `{name}`"
                )));
            }
            let value = value.ok_or_else(|| {
                PlanError::invalid(format!(
                    "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{name}`"
                ))
            })?;
            let value = self.resolve_partition_literal(value, field, state).await?;
            builder = builder.filter(self.delta_partition_filter(field, value)?)?;
        }
        let columns = partition_fields
            .into_iter()
            .map(|(name, field)| col(field.name()).alias(name));
        Ok(builder.project(columns)?.distinct()?.build()?)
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
        let mut seen = std::collections::HashSet::new();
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

    fn delta_partition_filter(&self, field: &Field, value: ScalarValue) -> PlanResult<Expr> {
        use datafusion_expr::{Operator, binary_expr};
        use sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME;
        use sail_data_source::listing::cast_catalog_partition_value;

        // ShowDeltaPartitionsCommand compares the column to a string literal with <=>.
        // Unlike assignment, Spark's string promotion widens both comparison operands.
        let column = col(field.name());
        let ScalarValue::Utf8(Some(text)) = value else {
            return Ok(column.is_null());
        };
        let ansi = self.config.ansi_mode;
        let ty = field.data_type();
        let comparison_type = match ty {
            ty if ansi && ty.is_signed_integer() => &DataType::Int64,
            ty if ansi && (ty.is_floating() || ty.is_decimal()) => &DataType::Float64,
            DataType::Decimal32(_, scale)
            | DataType::Decimal64(_, scale)
            | DataType::Decimal128(_, scale)
            | DataType::Decimal256(_, scale)
                if *scale > 0 =>
            {
                &DataType::Float64
            }
            ty => ty,
        };
        let column = if comparison_type != ty {
            cast(column, comparison_type.clone())
        } else {
            column
        };
        let literal = if comparison_type.is_string() {
            ScalarValue::Utf8(Some(text)).cast_to(comparison_type)?
        } else if matches!(
            comparison_type,
            DataType::Binary | DataType::BinaryView | DataType::LargeBinary
        ) {
            ScalarValue::Binary(Some(text.into_bytes())).cast_to(comparison_type)?
        } else if text == DEFAULT_PARTITION_NAME && ansi {
            return Err(PlanError::invalid(format!(
                "[CAST_INVALID_INPUT] Cannot cast '{text}' to {comparison_type}"
            )));
        } else {
            cast_catalog_partition_value(text, comparison_type, ansi, &self.config.session_timezone)
                .map_err(|e| PlanError::invalid(format!("[CAST_INVALID_INPUT] {e}")))?
        };
        Ok(binary_expr(
            column,
            Operator::IsNotDistinctFrom,
            lit(literal),
        ))
    }

    pub(super) async fn validate_delta_replacement_generated_columns(
        &self,
        table: &spec::ObjectName,
        requested: &Schema,
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        if !self.alter_table_target_is_delta(table, false).await? {
            return Ok(());
        }
        let Some(info) = self.resolve_table_info(table, state).await? else {
            return Ok(());
        };
        let generated = requested
            .fields()
            .iter()
            .filter_map(|field| {
                info.columns
                    .iter()
                    .find(|column| column.name.eq_ignore_ascii_case(field.name()))
                    .and_then(|column| column.generated_always_as.as_deref())
                    .map(|expression| (field, expression))
            })
            .collect::<Vec<_>>();
        if generated.is_empty() {
            return Ok(());
        }
        let input = Schema::new(
            requested
                .fields()
                .iter()
                .filter(|field| {
                    !generated
                        .iter()
                        .any(|(generated, _)| generated.name() == field.name())
                })
                .cloned()
                .collect::<Vec<_>>(),
        );
        let names = state.register_fields(input.fields());
        let input = Arc::new(DFSchema::try_from(rename_schema(&input, &names)?)?);
        let mut expressions = Vec::with_capacity(generated.len());
        for (field, expression) in &generated {
            let expression = self
                .resolve_expression(parse_delta_generation_expr(expression)?, &input, state)
                .await?;
            expressions.push(expression.alias(field.name()));
        }
        let projection = LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: input,
        }))
        .project(expressions)?
        .build()?;
        let session = self.ctx.state();
        let analyzed = session.analyzer().execute_and_check(
            projection,
            session.config_options().as_ref(),
            |_, _| {},
        )?;
        for ((field, _), actual) in generated.iter().zip(analyzed.schema().fields()) {
            if !same_delta_column_type(field.data_type(), actual.data_type()) {
                return Err(PlanError::invalid(format!(
                    "[DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH] Generated column '{}' has type {}, but its expression has type {}",
                    field.name(),
                    field.data_type(),
                    actual.data_type(),
                )));
            }
        }
        Ok(())
    }

    pub(super) async fn resolve_delta_alter_table_or_catalog(
        &self,
        table: spec::ObjectName,
        if_exists: bool,
        operation: spec::AlterTableOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if let Some(key) = delta_constraint_property_mutation_key(&operation)
            && self.alter_table_target_is_delta(&table, if_exists).await?
        {
            return Err(PlanError::invalid(format!(
                "[DELTA_ADD_CONSTRAINTS] Please use ALTER TABLE ADD CONSTRAINT to add CHECK constraints. Invalid property: {key}"
            )));
        }
        match operation {
            spec::AlterTableOperation::AddCheckConstraint { name, expression } => {
                self.resolve_delta_add_check_constraint(
                    table,
                    if_exists,
                    name.into(),
                    expression,
                    state,
                )
                .await
            }
            other => {
                self.resolve_catalog_alter_table(table, if_exists, other, state)
                    .await
            }
        }
    }

    async fn alter_table_target_is_delta(
        &self,
        table: &spec::ObjectName,
        if_exists: bool,
    ) -> PlanResult<bool> {
        match self
            .ctx
            .extension::<CatalogManager>()?
            .get_table(table.parts())
            .await
        {
            Ok(status) => match status.kind {
                TableKind::Table { format, .. } => Ok(is_delta_format(&format)),
                _ => Ok(false),
            },
            Err(CatalogError::NotFound(_, _)) if if_exists => Ok(false),
            Err(CatalogError::NotFound(_, _)) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub(super) fn delta_schema_options(
        options: &[OptionLayer],
        mode: &WriteMode,
    ) -> PlanResult<(bool, bool)> {
        let merge = Self::resolve_boolean_write_option(options, &["mergeSchema", "merge_schema"])?
            .unwrap_or(false);
        let overwrite =
            Self::resolve_boolean_write_option(options, &["overwriteSchema", "overwrite_schema"])?
                .unwrap_or(false);
        if !overwrite
            || matches!(
                mode,
                WriteMode::TruncateIf { .. }
                    | WriteMode::SaveAsTableOverwrite {
                        replace_where: Some(_)
                    }
            )
        {
            return Ok((merge, false));
        }
        // Layout writes can specify both options because the Delta planner rejects
        // any actual schema change. Append ignores overwriteSchema altogether.
        if Self::resolve_boolean_write_option(options, &["dataChange", "data_change"])?
            == Some(false)
        {
            return Ok((merge, !matches!(mode, WriteMode::Append { .. })));
        }
        if merge {
            return Err(PlanError::invalid(
                "Cannot specify both mergeSchema and overwriteSchema options",
            ));
        }
        Ok((false, true))
    }

    /// Resolve names before assignment casts and the retained-row union. DataFusion
    /// struct casts match exact names and can otherwise replace a child with null.
    pub(super) fn align_delta_columns(
        input: LogicalPlan,
        target: &Schema,
        column_match: &WriteColumnMatch,
        alignment: DeltaColumnAlignment,
    ) -> PlanResult<LogicalPlan> {
        let by_name = matches!(column_match, WriteColumnMatch::ByName);
        let stored = target
            .fields()
            .iter()
            .map(|field| (spark_case_insensitive_name_key(field.name()), field))
            .collect::<HashMap<_, _>>();
        let mut changed = false;
        let mut expressions = Vec::with_capacity(input.schema().fields().len());
        for (i, (column, field)) in input
            .schema()
            .columns()
            .into_iter()
            .zip(input.schema().fields())
            .enumerate()
        {
            let mut value = col(column);
            let target = if by_name {
                stored
                    .get(&spark_case_insensitive_name_key(field.name()))
                    .copied()
            } else {
                target.fields().get(i)
            };
            if let Some(target) = target {
                let normalized = layout_nested_type(field, target, by_name, alignment)?;
                let name = if by_name { target.name() } else { field.name() };
                let rename = &normalized != field.data_type();
                let align = alignment == DeltaColumnAlignment::Assignment
                    && super::write::needs_delta_nested_cast(&normalized, target);
                if rename {
                    value = ScalarUDF::from(StructRename::new(normalized)).call(vec![value]);
                }
                if align {
                    // An explicit by-name cast fills missing nullable fields inside lists and maps.
                    value = cast(value, target.data_type().clone());
                }
                if rename || align || name != field.name() {
                    value = value.alias(name);
                    changed = true;
                }
            }
            expressions.push(value);
        }
        if !changed {
            return Ok(input);
        }
        Ok(LogicalPlanBuilder::new(input)
            .project(expressions)?
            .build()?)
    }

    pub(super) async fn rewrite_data_source_delta_table_features(
        &self,
        input: LogicalPlan,
        format: &str,
        mode: &mut WriteMode,
        info: &mut SinkInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !is_delta_format(format) {
            return Ok(input);
        }
        // A path or staged V1 overwrite can retry after the table definition
        // has changed. Only the physical planner has the transaction snapshot.
        let retry = matches!(mode, WriteMode::Replace { .. })
            && ["txnAppId", "txnVersion"]
                .iter()
                .all(|key| find_write_option(&info.options, key).is_some());
        let original = retry.then(|| input.clone());
        let rewritten = self
            .rewrite_delta_table_features(input, format, mode, info, state)
            .await;
        // Only defer schema and expression validation. Propagate storage,
        // execution and internal failures immediately.
        match (rewritten, original) {
            (Err(PlanError::AnalysisError(message)), Some(input)) => {
                info.delta_retry_validation_error = Some(WriteValidationError::Analysis(message));
                Ok(input)
            }
            (Err(PlanError::InvalidArgument(message)), Some(input)) => {
                info.delta_retry_validation_error =
                    Some(WriteValidationError::InvalidArgument(message));
                Ok(input)
            }
            (result, _) => result,
        }
    }

    async fn rewrite_delta_table_features(
        &self,
        input: LogicalPlan,
        format: &str,
        mode: &mut WriteMode,
        info: &mut SinkInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let (merge_schema, effective_overwrite_schema) =
            Self::delta_schema_options(&info.options, mode)?;
        if effective_overwrite_schema
            && !matches!(
                mode,
                WriteMode::Replace { .. } | WriteMode::Truncate | WriteMode::TruncatePartitions
            )
        {
            return Err(PlanError::invalid(
                "overwriteSchema option can only be used with overwrite save mode",
            ));
        }
        let is_full_overwrite = matches!(mode, WriteMode::Replace { .. });
        if is_full_overwrite && effective_overwrite_schema {
            let dynamic_partition_overwrite = Self::resolve_delta_partition_overwrite_mode(
                &info.options,
                self.config.dynamic_partition_overwrite,
            )?;
            if dynamic_partition_overwrite && !info.partition_by.is_empty() {
                return Err(PlanError::invalid(
                    "[DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot use overwriteSchema with dynamic partition overwrite mode",
                ));
            }
        }
        let Some(path) = find_path_in_options(&info.options) else {
            return Ok(input);
        };

        let registry = self.ctx.extension::<DataSourceRegistry>().map_err(|e| {
            PlanError::invalid(format!(
                "failed to access lake source registry for Delta path `{path}`: {e}",
            ))
        })?;
        let lake_source = registry.get_lake_source(format).map_err(|e| {
            PlanError::invalid(format!(
                "failed to resolve lake source `{}` for Delta path `{path}`: {e}",
                format
            ))
        })?;
        let source_info = SourceInfo {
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
        };
        let metadata = match lake_source
            .infer_metadata(&self.ctx.state(), source_info)
            .await
        {
            Ok(metadata) => metadata,
            Err(e) => {
                log::debug!(
                    "skipping Delta table feature rewrite for path `{path}` because existing table metadata could not be loaded: {e}"
                );
                return Ok(input);
            }
        };

        if info.lakehouse_table.is_none()
            && metadata
                .properties
                .iter()
                .any(|(key, value)| is_catalog_managed_property(key, value))
        {
            return Ok(input);
        }

        if is_full_overwrite && effective_overwrite_schema {
            let mut combined_options = vec![OptionLayer::TablePropertyList {
                items: metadata.properties.clone(),
            }];
            combined_options.extend(info.options.clone());
            let dynamic_partition_overwrite = Self::resolve_delta_partition_overwrite_mode(
                &combined_options,
                self.config.dynamic_partition_overwrite,
            )?;
            let existing_is_partitioned = metadata
                .partition_by
                .as_ref()
                .is_some_and(|parts| !parts.is_empty());
            if dynamic_partition_overwrite
                && (!info.partition_by.is_empty() || existing_is_partitioned)
            {
                return Err(PlanError::invalid(
                    "[DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot use overwriteSchema with dynamic partition overwrite mode",
                ));
            }
            let effective_partition_by: Vec<String> =
                info.partition_by.iter().map(|p| p.column.clone()).collect();
            return self
                .apply_retained_delta_check_constraints(
                    input,
                    &metadata.properties,
                    &effective_partition_by,
                    state,
                )
                .await;
        }

        let input = if Self::is_delta_layout_write(&info.options) {
            Self::align_delta_columns(
                input,
                &metadata.schema,
                &WriteColumnMatch::ByName,
                DeltaColumnAlignment::Layout,
            )?
        } else {
            input
        };

        let partition_columns: Vec<String> = metadata
            .partition_by
            .as_ref()
            .map(|parts| parts.iter().map(|p| p.column.clone()).collect())
            .unwrap_or_default();
        let columns = metadata
            .schema
            .fields()
            .iter()
            .map(|field| {
                let features = ColumnFeatures::from_field(field);
                let is_partition = partition_columns.iter().any(|p| {
                    if self.config.case_sensitive {
                        p == field.name()
                    } else {
                        p.eq_ignore_ascii_case(field.name())
                    }
                });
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
                    is_partition,
                    is_bucket: false,
                    is_cluster: false,
                }
            })
            .collect::<Vec<_>>();
        let constraints = delta_constraints_from_schema_and_properties(
            metadata.schema.fields().iter().map(|field| field.as_ref()),
            &metadata.properties,
        )?;
        let has_column_expressions = columns.iter().any(|column| {
            column.generated_always_as.is_some()
                || column.default.is_some()
                || column.identity.is_some()
        });
        let table_info = TableInfo {
            catalog_table: None,
            default_values: Default::default(),
            lakehouse_table: info.lakehouse_table.clone(),
            columns,
            location: Some(path),
            format: format.to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            properties: metadata.properties,
            write_options: vec![],
        };
        // Delta resolves supplied names against the stored spelling even in a
        // case-sensitive session. Keep the original field set during expression
        // validation so missing dependencies and subscripts remain detectable.
        let original_schema = Arc::clone(input.schema());
        let check_input = is_full_overwrite
            && (!constraints.is_empty()
                || table_info
                    .columns
                    .iter()
                    .any(|c| c.generated_always_as.is_some()));
        let input = if is_full_overwrite && (has_column_expressions || !constraints.is_empty()) {
            Self::align_delta_columns(
                input,
                &metadata.schema,
                &WriteColumnMatch::ByName,
                DeltaColumnAlignment::Expression,
            )?
        } else {
            input
        };
        if is_full_overwrite {
            Self::validate_delta_writer_columns(input.schema(), &table_info, mode)?;
            self.validate_delta_overwrite_input(
                &original_schema,
                input.schema(),
                &table_info.columns,
                &constraints,
                state,
            )
            .await?;
            if has_column_expressions {
                self.validate_delta_write_types(input.schema(), &table_info, merge_schema)?;
            }
        }
        if !mode.is_replace_matching()
            && !has_column_expressions
            && !Self::plan_has_default_column_value(&input)?
            && constraints.is_empty()
        {
            return Ok(input);
        }

        self.validate_replace_matching(
            mode,
            &input,
            &WriteColumnMatch::ByName,
            &table_info,
            info.sql_insert,
            merge_schema,
        )?;
        let input = self
            .resolve_replace_on(mode, input, &WriteColumnMatch::ByName, &table_info, state)
            .await?;
        let input = self.align_replace_matching_columns(
            input,
            mode,
            &WriteColumnMatch::ByName,
            &table_info,
            info.sql_insert,
            merge_schema,
        )?;
        if (merge_schema || is_full_overwrite)
            && !has_column_expressions
            && !Self::plan_has_default_column_value(&input)?
        {
            return self
                .apply_delta_check_constraints_with_table_columns(
                    input,
                    constraints,
                    Some(&table_info.columns),
                    is_full_overwrite.then_some(metadata.schema.fields()),
                    &partition_columns,
                    state,
                )
                .await;
        }
        // Fill missing nullable fields only after validating the incoming shape.
        // CHECK expressions still need to distinguish absent subscript targets.
        let input = if is_full_overwrite && !merge_schema && !check_input {
            Self::align_delta_columns(
                input,
                &metadata.schema,
                &WriteColumnMatch::ByName,
                DeltaColumnAlignment::Assignment,
            )?
        } else {
            input
        };
        // Full V1 overwrites can also evolve the schema while evaluating existing
        // generated, identity and default columns. Keep new input fields in the projection.
        let table_info =
            if check_input || (merge_schema && (mode.is_replace_matching() || is_full_overwrite)) {
                self.extend_replace_matching_schema(
                    &table_info,
                    input.schema(),
                    &WriteColumnMatch::ByName,
                    merge_schema,
                )?
            } else {
                table_info
            };
        info.identity_columns_to_track
            .extend(Self::omitted_identity_columns(
                &input,
                &WriteColumnMatch::ByName,
                &table_info,
            )?);
        let input = if mode.is_replace_matching()
            && input.schema().fields().len() < table_info.columns.len()
        {
            Box::pin(self.rewrite_write_input_with_column_expressions(
                input,
                WriteColumnMatch::ByName,
                &table_info,
                state,
            ))
            .await?
        } else {
            // Explicitly supplied generated values are checked against the
            // stored expression. Only dotted references may use omitted fields.
            // Omitted generated values already resolved against raw input above.
            let mut scope = state.enter_config_scope();
            if check_input {
                scope.state().config_mut().omitted_struct_fields =
                    Some(metadata.schema.fields().clone());
            }
            Box::pin(self.rewrite_write_input(
                input,
                WriteColumnMatch::ByName,
                &table_info,
                scope.state(),
            ))
            .await?
        };
        self.apply_delta_check_constraints_with_table_columns(
            input,
            constraints,
            Some(&table_info.columns),
            is_full_overwrite.then_some(metadata.schema.fields()),
            &partition_columns,
            state,
        )
        .await
    }

    // Delta resolves omitted generation expressions against the incoming
    // fields and defaults, before padding missing nullable fields with NULL.
    async fn validate_delta_overwrite_input(
        &self,
        original: &DFSchema,
        input: &DFSchema,
        columns: &[TableColumnStatus],
        constraints: &[DeltaCheckConstraint],
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        let mut supplied = HashMap::new();
        // Alignment renames fields in place without changing their order.
        for (source, field) in original.fields().iter().zip(input.fields()) {
            // Reject empty Parquet groups without removing untyped fields
            // from the schema used to resolve omitted generation expressions.
            delta_overwrite_field(field)?;
            supplied.insert(
                spark_case_insensitive_name_key(field.name()),
                (source.as_ref(), field.as_ref()),
            );
        }
        // Delta's SchemaMergingUtils.transformColumns compares original names
        // exactly at every level when detecting dependency type changes. The
        // write must still satisfy ordinary type compatibility and CHECKs.
        let mut changed = Vec::new();
        for column in columns {
            if let Some((source, _)) = supplied.get(&spark_case_insensitive_name_key(&column.name))
                && source.name() == &column.name
            {
                delta_changed_field_paths(
                    &column.data_type,
                    source.data_type(),
                    std::slice::from_ref(&column.name),
                    &mut changed,
                );
            }
        }
        if !changed.is_empty() {
            for constraint in constraints {
                if matches!(constraint.violation, DeltaConstraintViolation::Check) {
                    validate_delta_dependent_expression(
                        &constraint.expression,
                        &changed,
                        columns,
                        "DELTA_CONSTRAINT_DATA_TYPE_MISMATCH",
                    )?;
                }
            }
            for column in columns {
                if let Some(expression) = &column.generated_always_as {
                    validate_delta_dependent_expression(
                        expression,
                        &changed,
                        columns,
                        "DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH",
                    )?;
                }
            }
        }
        let mut fields = Vec::new();
        let mut expressions = Vec::new();
        for column in columns {
            if let Some((_, input)) =
                supplied.remove(&spark_case_insensitive_name_key(&column.name))
            {
                fields.push(if input.data_type().is_null() {
                    column.field()
                } else {
                    input.clone().with_name(&column.name)
                });
            } else if let Some(expression) = &column.generated_always_as {
                expressions.push(expression);
            } else if column.default.is_some() || column.identity.is_some() {
                fields.push(column.field());
            }
        }
        if expressions.is_empty() {
            return Ok(());
        }
        let schema = Schema::new(fields);
        let ids = state.register_fields(schema.fields());
        let schema = Arc::new(DFSchema::try_from(rename_schema(&schema, &ids)?)?);
        for expression in expressions {
            self.resolve_expression(parse_delta_generation_expr(expression)?, &schema, state)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn validate_delta_create_checks(
        &self,
        table: &spec::ObjectName,
        mode: spec::CreateTableMode,
        columns: &[sail_catalog::provider::CreateTableColumnOptions],
        options: &[(String, String)],
        properties: &[(String, String)],
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        let mut constraints = delta_check_constraints_from_properties(options);
        upsert_delta_check_constraints(&mut constraints, properties);
        // Registering a location without a schema uses the existing log's constraints.
        // The lake source checks declared properties against that log.
        if constraints.is_empty() || columns.is_empty() {
            return Ok(());
        }
        if mode == spec::CreateTableMode::CreateIfNotExists {
            match self
                .ctx
                .extension::<CatalogManager>()?
                .get_table(table.parts())
                .await
            {
                Ok(_) => return Ok(()),
                Err(CatalogError::NotFound(_, _)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let fields = columns
            .iter()
            .map(|column| {
                Field::new(
                    state.register_field_name(&column.name),
                    column.data_type.clone(),
                    column.nullable,
                )
                .with_metadata(column.metadata.clone())
            })
            .collect::<Vec<_>>();
        let schema = Arc::new(DFSchema::try_from(Schema::new(fields))?);
        let checks = self
            .resolve_delta_check_constraints(constraints, &schema, &[], state)
            .await?;
        // A schema-only CREATE has no writer to analyze the predicates before committing.
        let projection = LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema,
        }))
        .project(checks.into_iter().map(|check| check.expr.alias(check.name)))?
        .build()?;
        let session = self.ctx.state();
        session.analyzer().execute_and_check(
            projection,
            session.config_options().as_ref(),
            |_, _| {},
        )?;
        Ok(())
    }

    async fn resolve_delta_check_expression(
        &self,
        name: &str,
        source: &str,
        expression: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;
        use sail_python_udf::udf::pyspark_udf::PySparkUDF;

        // BETWEEN lowers to two ordinary comparisons and is no longer distinguishable
        // from an allowed predicate afterwards. Inspect dedicated SQL syntax as well
        // as the function calls checked during name resolution.
        let mut unsupported = None;
        crate::resolver::query::visit_expression_with_lambda_scope(
            &expression,
            false,
            &mut |node, _| match node {
                spec::Expr::Between { .. } => unsupported = Some("BETWEEN"),
                spec::Expr::SimilarTo { .. } => unsupported = Some("SIMILAR TO"),
                _ => {}
            },
        );
        if let Some(kind) = unsupported {
            return Err(PlanError::analysis(format!(
                "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use {kind}"
            )));
        }
        // Resolve column and lambda bindings before checking parenthesis-free functions.
        // Later lowering can replace a session function with an ordinary string literal.
        let mut scope = state.enter_config_scope();
        scope.state().config_mut().validate_scalar_function = Some(checks::validate_builtin);
        let expr = self.resolve_expression(expression, schema, scope.state()).await.map_err(|error| {
            match error {
                PlanError::AnalysisError(message) => PlanError::analysis(format!(
                    "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: {message}"
                )),
                other => other,
            }
        })?;
        let data_type = expr.get_type(schema)?;
        if data_type != DataType::Boolean {
            return Err(PlanError::invalid(format!(
                "[DELTA_NON_BOOLEAN_CHECK_CONSTRAINT] Delta CHECK constraint `{name}` expression `{source}` must evaluate to BOOLEAN, got {data_type}"
            )));
        }
        if expr.exists(|node| {
            Ok(matches!(node, Expr::ScalarFunction(call) if call.func.inner().is::<PySparkUDF>()))
        })? {
            return Err(PlanError::analysis(format!(
                "[DELTA_UDF_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a user-defined function"
            )));
        }
        if expr.is_volatile() {
            return Err(PlanError::analysis(format!(
                "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
            )));
        }
        if expr.exists(|node| Ok(matches!(node, Expr::AggregateFunction(_))))? {
            return Err(PlanError::analysis(format!(
                "[DELTA_AGGREGATE_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use an aggregate"
            )));
        }
        if expr.exists(|node| {
            // GetStructField, GetMapValue and GetArrayItem are allowed by Delta,
            // but projecting one field of every struct in an array is not.
            Ok(matches!(node, Expr::ScalarFunction(call) if call.func.inner().is::<ArrayStructField>())
                || matches!(
                node,
                Expr::WindowFunction(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
                    | Expr::ScalarSubquery(_)
            ))
        })? {
            return Err(PlanError::analysis(format!(
                "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use windows, subqueries or array-of-struct field projection"
            )));
        }
        Ok(expr)
    }

    async fn resolve_delta_add_check_constraint(
        &self,
        table: spec::ObjectName,
        if_exists: bool,
        name: String,
        expression: spec::ExprWithSource,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if name.eq_ignore_ascii_case("__CHAR_VARCHAR_STRING_LENGTH_CHECK__") {
            return Err(PlanError::invalid(
                "Cannot use reserved constraint name `__CHAR_VARCHAR_STRING_LENGTH_CHECK__`",
            ));
        }
        let manager = self.ctx.extension::<CatalogManager>()?;
        let table_parts: Vec<String> = table.clone().into();
        let lookup = match Self::lookup_catalog_table(&manager, &table_parts, state).await {
            Ok(lookup) => lookup,
            Err(CatalogError::NotFound(_, _)) if if_exists => {
                return Ok(LogicalPlanBuilder::empty(false).build()?);
            }
            Err(CatalogError::NotFound(_, _)) => {
                return Err(PlanError::invalid(format!(
                    "table does not exist: {table:?}"
                )));
            }
            Err(e) => return Err(e.into()),
        };
        let (status, resolved) = lookup.as_ref();
        let TableKind::Table {
            columns: _,
            location,
            format,
            properties,
            ..
        } = &status.kind
        else {
            return Err(PlanError::invalid(
                "ALTER TABLE ADD CONSTRAINT is only supported for tables",
            ));
        };
        if !is_delta_format(format) {
            return Err(PlanError::unsupported(
                "ALTER TABLE ADD CONSTRAINT is only supported for Delta Lake tables",
            ));
        }
        let Some(location) = location.as_deref() else {
            return Err(PlanError::invalid(format!(
                "Delta table `{table:?}` does not have a storage location"
            )));
        };
        let resolved = resolved
            .as_ref()
            .ok_or_else(|| PlanError::internal("catalog table without lakehouse resolution"))?;
        let lakehouse_table = self
            .begin_resolved_table_access(resolved, LakehouseOperation::Read)
            .await?;
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let lake_source = registry.get_lake_source(format)?;
        let effective_properties = match lake_source
            .table_properties(
                &self.ctx.state(),
                SourceInfo {
                    paths: vec![location.to_string()],
                    lakehouse_table: Some(lakehouse_table.clone()),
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
                },
            )
            .await
        {
            Ok(props) => props,
            Err(err) if is_missing_lake_path_error(&err) => properties.clone(),
            Err(err) => return Err(err.into()),
        };
        if delta_check_constraints_from_properties(&effective_properties)
            .iter()
            .any(|constraint| delta_constraint_names_equal(&constraint.name, &name))
        {
            return Err(PlanError::invalid(format!(
                "[DELTA_CONSTRAINT_ALREADY_EXISTS] Delta constraint `{name}` already exists"
            )));
        }

        let spec::ExprWithSource {
            expr,
            source: expression_source,
        } = expression;
        let expression_source = expression_source.ok_or_else(|| {
            PlanError::invalid(format!(
                "ALTER TABLE ADD CONSTRAINT `{name}` requires SQL source text for the CHECK expression"
            ))
        })?;

        let qualified_table = spec::ObjectName::from(resolved.execution.catalog_table.clone());
        let scan = self
            .resolve_query_plan(
                spec::QueryPlan {
                    node: spec::QueryNode::Read {
                        read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                            name: qualified_table,
                            temporal: None,
                            sample: None,
                            options: vec![],
                        })),
                        is_streaming: false,
                    },
                    plan_id: None,
                },
                state,
            )
            .await?;
        let schema = scan.schema().clone();
        let resolved_expr = self
            .resolve_delta_check_expression(&name, &expression_source, expr, &schema, state)
            .await?;

        let validation_error = ScalarUDF::from(RaiseError::new()).call(vec![lit(format!(
            "[DELTA_NEW_CHECK_CONSTRAINT_VIOLATION] CHECK constraint `{}` \
             (expression: {}) would be violated by existing data.",
            name, expression_source
        ))]);
        let validation = LogicalPlanBuilder::new(scan)
            .filter(Expr::IsNotTrue(Box::new(resolved_expr)))?
            .limit(0, Some(1))?
            .project(vec![
                validation_error.alias("__delta_constraint_validation"),
            ])?
            .build()?;

        let validated_version = match lake_source
            .current_table_version(
                &self.ctx.state(),
                SourceInfo {
                    paths: vec![location.to_string()],
                    lakehouse_table: Some(lakehouse_table),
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
                },
            )
            .await
        {
            Ok(version) => version,
            Err(err) if is_missing_lake_path_error(&err) => None,
            Err(err) => return Err(err.into()),
        };

        let command = self.resolve_catalog_command(CatalogCommand::AlterTable {
            table: table.into(),
            if_exists,
            options: AlterTableOptions::AddCheckConstraint {
                name,
                expression: expression_source,
                validated_version,
            },
        })?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(BarrierNode::new(
                vec![Arc::new(validation)],
                Arc::new(command),
            )),
        }))
    }

    pub(super) async fn rewrite_delta_check_constraints_from_options(
        &self,
        input: LogicalPlan,
        format: &str,
        info: &SinkInfo,
        table_columns: Option<&[TableColumnStatus]>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !is_delta_format(format) {
            return Ok(input);
        }
        let constraints = delta_check_constraints_from_option_layers(&info.options);
        let partition_columns: Vec<String> =
            info.partition_by.iter().map(|p| p.column.clone()).collect();
        self.apply_delta_check_constraints_with_table_columns(
            input,
            constraints,
            table_columns,
            None,
            &partition_columns,
            state,
        )
        .await
    }

    pub(super) async fn apply_retained_delta_check_constraints(
        &self,
        input: LogicalPlan,
        properties: &[(String, String)],
        partition_columns: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let constraints = delta_check_constraints_from_properties(properties);
        self.apply_delta_check_constraints_with_table_columns(
            input,
            constraints,
            None,
            None,
            partition_columns,
            state,
        )
        .await
    }

    pub(super) async fn apply_delta_table_constraints(
        &self,
        input: LogicalPlan,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !is_delta_format(&info.format) {
            return Ok(input);
        }
        let constraints = self.delta_constraints_from_table_info(info, state).await?;
        let partition_columns: Vec<String> =
            info.partition_by.iter().map(|p| p.column.clone()).collect();
        self.apply_delta_check_constraints_with_table_columns(
            input,
            constraints,
            Some(&info.columns),
            None,
            &partition_columns,
            state,
        )
        .await
    }

    pub(super) async fn resolve_delta_row_level_check_constraints(
        &self,
        format: &str,
        options: &[OptionLayer],
        partition_columns: &[String],
        target_schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<DeltaCheckConstraintExpr>> {
        if !is_delta_format(format) {
            return Ok(vec![]);
        }
        let mut properties = Vec::new();
        for layer in options {
            if let OptionLayer::TablePropertyList { items } | OptionLayer::OptionList { items } =
                layer
            {
                properties.extend(items.clone());
            }
        }

        // MERGE target schemas use opaque field IDs internally. Constraint source text and
        // diagnostics must use the corresponding user-facing names; resolving that source text
        // against `target_schema` maps it back to the opaque field safely.
        let target_field_names = Self::get_field_names(target_schema, state)?;
        let target_fields = target_schema
            .fields()
            .iter()
            .zip(target_field_names)
            .map(|(field, name)| field.as_ref().clone().with_name(name))
            .collect::<Vec<_>>();
        let constraints =
            delta_constraints_from_schema_and_properties(target_fields.iter(), &properties)?;
        self.resolve_delta_check_constraints(constraints, target_schema, partition_columns, state)
            .await
    }

    pub(super) async fn resolve_delta_update_generated_column_exprs(
        &self,
        target_schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, Expr)>> {
        let mut expressions = Vec::new();
        for field in target_schema.fields() {
            let Some(expression) = ColumnFeatures::from_field(field).generation_expression() else {
                continue;
            };
            let name = state
                .get_field_info(field.name())
                .map(|info| info.name().to_string())
                .unwrap_or_else(|_| field.name().clone());
            let expression = self
                .resolve_expression(
                    parse_delta_generation_expr(&expression)?,
                    target_schema,
                    state,
                )
                .await?;
            expressions.push((name, expression));
        }
        Ok(expressions)
    }

    pub(super) async fn resolve_delta_merge_generated_column_exprs(
        &self,
        target_schema: &DFSchemaRef,
        source_schema: &DFSchemaRef,
        merge_schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, Expr)>> {
        let mut out = Vec::new();
        for field in target_schema.fields() {
            let Some(expr_str) = ColumnFeatures::from_field(field).generation_expression() else {
                continue;
            };
            let actual_name = state
                .get_field_info(field.name())
                .map(|info| info.name().to_string())
                .unwrap_or_else(|_| field.name().clone());
            let spec_expr = parse_delta_generation_expr(&expr_str)?;
            let disambiguated = merge_disambiguate_unqualified_plan_ids(
                spec_expr,
                state,
                target_schema,
                source_schema,
                self.config.case_sensitive,
                false,
            );
            let resolved = self
                .resolve_expression(disambiguated, merge_schema, state)
                .await?;
            out.push((actual_name, resolved));
        }
        Ok(out)
    }

    async fn apply_delta_check_constraints_with_table_columns(
        &self,
        input: LogicalPlan,
        constraints: Vec<DeltaCheckConstraint>,
        table_columns: Option<&[TableColumnStatus]>,
        omitted_struct_fields: Option<&Fields>,
        extra_partition_columns: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if constraints.is_empty() {
            return Ok(input);
        }
        let mut partition_columns: Vec<String> = extra_partition_columns.to_vec();
        if let Some(table_columns) = table_columns {
            for col_status in table_columns.iter().filter(|c| c.is_partition) {
                if !partition_columns.iter().any(|existing| {
                    if self.config.case_sensitive {
                        existing == &col_status.name
                    } else {
                        existing.eq_ignore_ascii_case(&col_status.name)
                    }
                }) {
                    partition_columns.push(col_status.name.clone());
                }
            }
        }
        let original_schema = input.schema().clone();
        let field_ids = original_schema
            .fields()
            .iter()
            .map(|field| state.register_field_name(field.name().clone()))
            .collect::<Vec<_>>();
        let mut intermediate_exprs = input
            .schema()
            .columns()
            .into_iter()
            .zip(field_ids.iter())
            .map(|(column, field_id)| col(column).alias(field_id.clone()))
            .collect::<Vec<_>>();
        if let Some(table_columns) = table_columns {
            for table_col in table_columns {
                let present = original_schema.fields().iter().any(|field| {
                    if omitted_struct_fields.is_some() && field.data_type().is_null() {
                        return false;
                    }
                    if self.config.case_sensitive {
                        field.name() == &table_col.name
                    } else {
                        field.name().eq_ignore_ascii_case(&table_col.name)
                    }
                });
                if !present {
                    let omitted_id = state.register_field_name(table_col.name.clone());
                    let null_val = ScalarValue::try_from(&table_col.data_type)?;
                    intermediate_exprs.push(lit(null_val).alias(omitted_id));
                }
            }
        }
        let intermediate = LogicalPlanBuilder::new(input)
            .project(intermediate_exprs)?
            .build()?;
        let mut scope = state.enter_config_scope();
        scope.state().config_mut().omitted_struct_fields = omitted_struct_fields.cloned();
        let check_schema = delta_constraint_schema(intermediate.schema(), scope.state())?;
        let constraints = self
            .resolve_delta_check_constraints(
                constraints,
                &check_schema,
                &partition_columns,
                scope.state(),
            )
            .await?;
        let filtered = apply_delta_check_constraint_filter(intermediate, &constraints, None)?;
        let output_exprs = original_schema
            .fields()
            .iter()
            .zip(field_ids.iter())
            .map(|(field, field_id)| {
                let expr = col(Column::from_name(field_id));
                if field.metadata().is_empty() {
                    expr.alias(field.name().clone())
                } else {
                    expr.alias_with_metadata(
                        field.name().clone(),
                        Some(FieldMetadata::from(field.metadata().clone())),
                    )
                }
            })
            .collect::<Vec<_>>();
        Ok(LogicalPlanBuilder::new(filtered)
            .project(output_exprs)?
            .build()?)
    }

    async fn resolve_delta_check_constraints(
        &self,
        constraints: Vec<DeltaCheckConstraint>,
        schema: &DFSchemaRef,
        partition_columns: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<DeltaCheckConstraintExpr>> {
        let mut out = Vec::with_capacity(constraints.len());
        for constraint in constraints {
            let spec_expr =
                parse_delta_check_constraint_expr(&constraint.name, &constraint.expression)?;
            let expr = self
                .resolve_delta_check_expression(
                    &constraint.name,
                    &constraint.expression,
                    spec_expr,
                    schema,
                    state,
                )
                .await?;
            let expr = rewrite_expr_for_string_partition_normalization(
                expr,
                schema,
                partition_columns,
                self.config.case_sensitive,
                state,
            )?;
            out.push(DeltaCheckConstraintExpr {
                name: constraint.name,
                expression: constraint.expression,
                expr,
                violation: constraint.violation,
            });
        }
        Ok(out)
    }

    async fn delta_constraints_from_table_info(
        &self,
        info: &TableInfo,
        state: &PlanResolverState,
    ) -> PlanResult<Vec<DeltaCheckConstraint>> {
        if let Some(metadata) = self.infer_existing_delta_metadata(info, state).await? {
            return delta_constraints_from_schema_and_properties(
                metadata.schema.fields().iter().map(|field| field.as_ref()),
                &metadata.properties,
            );
        }
        let schema = info
            .columns
            .iter()
            .map(|column| column.field())
            .collect::<Vec<_>>();
        delta_constraints_from_schema_and_properties(schema.iter(), &info.properties)
    }

    async fn infer_existing_delta_metadata(
        &self,
        info: &TableInfo,
        state: &PlanResolverState,
    ) -> PlanResult<Option<sail_common_datafusion::lakesource::LakeSourceMetadata>> {
        let Some(location) = info.location.as_ref() else {
            return Ok(None);
        };
        let registry = self.ctx.extension::<DataSourceRegistry>().map_err(|e| {
            PlanError::invalid(format!(
                "failed to access lake source registry for Delta table `{location}`: {e}"
            ))
        })?;
        let lake_source = registry.get_lake_source(&info.format).map_err(|e| {
            PlanError::invalid(format!(
                "failed to resolve lake source `{}` for Delta table `{location}`: {e}",
                info.format
            ))
        })?;
        let source = SourceInfo {
            paths: vec![location.clone()],
            lakehouse_table: info.lakehouse_table.clone(),
            schema: None,
            constraints: Default::default(),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            options: vec![OptionLayer::TablePropertyList {
                items: info.properties.clone(),
            }],
            read_case_sensitive: self.config.case_sensitive,
            snapshot_pins: state.existing_lake_snapshot_pins(),
        };
        match lake_source.infer_metadata(&self.ctx.state(), source).await {
            Ok(metadata) => Ok(Some(metadata)),
            Err(e) => {
                log::debug!(
                    "skipping Delta metadata constraint inference for `{location}` because metadata could not be loaded: {e}"
                );
                Ok(None)
            }
        }
    }
}

impl PlanResolver<'_> {
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/DeltaInsertCastSupport.scala#L397-L413
    /// Return conversions for which an Arrow cast would compare or store a different
    /// value. Leave ordinary casts to the shared insert alignment.
    pub(super) fn replace_matching_cast(
        &self,
        value: Expr,
        from_field: &Field,
        to_field: &Field,
    ) -> PlanResult<Option<Expr>> {
        let (from, to) = (from_field.data_type(), to_field.data_type());
        let from_variant = is_variant_storage_field(from_field);
        let to_variant = is_variant_storage_field(to_field);
        if from_variant && to_variant {
            // Variant storage fields (`value`, `metadata`) must not be cast positionally.
            return Ok(None);
        }
        if from.is_null() || (!from_variant && !to_variant && from == to) {
            return Ok(None);
        }
        let policy = self.config.store_assignment_policy;
        let legacy = policy == StoreAssignmentPolicy::Legacy;
        let zone = &self.config.session_timezone;
        let invalid = |kind: &str| {
            PlanError::analysis(format!(
                "[DATATYPE_MISMATCH.CAST_{kind}] Cannot cast {from} to {to} for REPLACE USING or REPLACE ON"
            ))
        };
        if to_variant {
            if !can_cast_to_variant(from_field, false) {
                return Err(invalid("WITHOUT_SUGGESTION"));
            }
            if policy == StoreAssignmentPolicy::Strict {
                return Err(PlanError::analysis(format!(
                    "[CANNOT_UP_CAST_DATATYPE] Cannot up cast {from} to VARIANT"
                )));
            }
            return Ok(Some(
                ScalarUDF::new_from_impl(CastToVariant::new()).call(vec![value]),
            ));
        }
        if from_variant {
            if to.is_nested() {
                return Err(invalid("WITHOUT_SUGGESTION"));
            }
            if policy == StoreAssignmentPolicy::Strict {
                return Err(PlanError::analysis(format!(
                    "[CANNOT_UP_CAST_DATATYPE] Cannot up cast VARIANT to {to}"
                )));
            }
            let service = self.ctx.extension::<PlanService>()?;
            let data_type_string = service.plan_formatter().data_type_to_simple_string(to)?;
            let session_timezone = self.config.session_timezone_label();
            return Ok(Some(
                ScalarUDF::new_from_impl(VariantGet::new(legacy, session_timezone)).call(vec![
                    value,
                    lit("$"),
                    lit(data_type_string),
                ]),
            ));
        }
        let result = match (from, to) {
            (DataType::Struct(src), DataType::Struct(dst)) => {
                let mut seen = std::collections::HashSet::with_capacity(src.len());
                let duplicate_names = src.iter().any(|f| !seen.insert(f.name().as_str()));
                let (source, source_names) = if duplicate_names {
                    let names = (0..src.len())
                        .map(|index| format!("__sail_cast_{index}"))
                        .collect::<Vec<_>>();
                    let renamed_fields = src
                        .iter()
                        .zip(&names)
                        .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
                        .collect();
                    (
                        ScalarUDF::from(StructRename::new(DataType::Struct(renamed_fields)))
                            .call(vec![value.clone()]),
                        names,
                    )
                } else {
                    (
                        value.clone(),
                        src.iter().map(|f| f.name().clone()).collect(),
                    )
                };
                let mut changed = false;
                let mut fields = Vec::with_capacity(src.len());
                for ((s, name), t) in src.iter().zip(source_names).zip(dst) {
                    let child = source.clone().field(name);
                    let child_source = if from_field.is_nullable() && !s.is_nullable() {
                        Arc::new(s.as_ref().clone().with_nullable(true))
                    } else {
                        Arc::clone(s)
                    };
                    let child = match self.replace_matching_cast(child.clone(), &child_source, t)? {
                        Some(converted) => {
                            changed = true;
                            cast(converted, t.data_type().clone())
                        }
                        None if is_variant_storage_field(s) && is_variant_storage_field(t) => {
                            if s.data_type() == t.data_type() {
                                child
                            } else {
                                cast(child, t.data_type().clone())
                            }
                        }
                        None => {
                            cast_struct_positionally(child, s.data_type(), t.data_type(), false)
                        }
                    };
                    fields.push(child);
                }
                if !changed {
                    return Ok(None);
                }
                let names = dst.iter().map(|f| f.name().clone()).collect();
                let rebuilt = ScalarUDF::from(StructFromFields::new(names)).call(fields);
                when(value.is_null(), lit(ScalarValue::try_new_null(to)?))
                    .otherwise(cast(rebuilt, to.clone()))?
            }
            (
                DataType::List(s) | DataType::LargeList(s),
                DataType::List(t) | DataType::LargeList(t),
            ) => {
                let parameter = "__sail_value".to_string();
                let element = Expr::LambdaVariable(LambdaVariable::new(
                    parameter.clone(),
                    Some(Arc::clone(s)),
                ));
                let Some(body) = self.replace_matching_cast(element, s, t)? else {
                    return Ok(None);
                };
                let transformed = Expr::HigherOrderFunction(HigherOrderFunction::new(
                    Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
                    vec![value, Expr::Lambda(Lambda::new(vec![parameter], body))],
                ));
                cast(transformed, to.clone())
            }
            (DataType::Map(s, _), DataType::Map(t, _)) => {
                let entries = ScalarUDF::from(MapEntries::new()).call(vec![value]);
                let s_list = Field::new(
                    "entries",
                    DataType::List(Arc::clone(s)),
                    from_field.is_nullable(),
                );
                let t_list = Field::new(
                    "entries",
                    DataType::List(Arc::clone(t)),
                    to_field.is_nullable(),
                );
                let Some(converted) = self.replace_matching_cast(entries, &s_list, &t_list)? else {
                    return Ok(None);
                };
                let last_win = self.config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
                ScalarUDF::from(MapFromEntries::new(last_win)).call(vec![converted])
            }
            _ if policy == StoreAssignmentPolicy::Strict
                && !super::merge::strict_store_assignment_compatible(from, to) =>
            {
                return Err(PlanError::analysis(format!(
                    "[CANNOT_UP_CAST_DATATYPE] Cannot up cast {from} to {to}"
                )));
            }
            // Arrow can wrap a scalar in a singleton list. Spark rejects that assignment.
            (_, DataType::List(_) | DataType::LargeList(_)) => {
                return Err(invalid("WITHOUT_SUGGESTION"));
            }
            (DataType::Date32, _) if legacy && (to.is_numeric() || to == &DataType::Boolean) => {
                lit(ScalarValue::try_new_null(to)?)
            }
            (DataType::Date32, _) if to.is_numeric() => {
                return Err(invalid("WITH_FUNC_SUGGESTION"));
            }
            (_, DataType::Date32) if from.is_numeric() => {
                return Err(invalid(if legacy {
                    "WITHOUT_SUGGESTION"
                } else {
                    "WITH_FUNC_SUGGESTION"
                }));
            }
            (DataType::Timestamp(_, None), _) if to.is_numeric() => {
                return Err(invalid("WITHOUT_SUGGESTION"));
            }
            (_, DataType::Timestamp(_, None)) if from.is_numeric() => {
                return Err(invalid("WITHOUT_SUGGESTION"));
            }
            (_, DataType::Boolean) if from.is_decimal() => {
                value.not_eq(lit(ScalarValue::new_zero(from)?))
            }
            (DataType::Boolean, _) if to.is_decimal() => {
                let integer = cast(value, DataType::Int8);
                if legacy {
                    try_cast(integer, to.clone())
                } else {
                    cast(integer, to.clone())
                }
            }
            (DataType::Timestamp(_, Some(_)), DataType::Boolean) if legacy => {
                cast(value, DataType::Int64).not_eq(lit(0_i64))
            }
            (DataType::Boolean, DataType::Timestamp(_, Some(_))) if legacy => {
                cast(cast(value, DataType::Int64), to.clone())
            }
            _ if from.is_signed_integer() && to.is_binary() => {
                if !legacy {
                    return Err(invalid("WITH_CONF_SUGGESTION"));
                }
                // Spark uses the source width and big-endian byte order.
                let width = lit(2 * from.primitive_width().unwrap_or_default() as i64);
                let hex = right(to_hex(value), width.clone());
                ScalarUDF::from(UnHex::new()).call(vec![lpad(vec![hex, width, lit("0")])])
            }
            _ if from.is_numeric() && to.is_binary() => return Err(invalid("WITHOUT_SUGGESTION")),
            (_, DataType::Date32) if from.is_string() => {
                ScalarUDF::from(Date::new(legacy)).call(vec![value])
            }
            (_, DataType::Timestamp(TimeUnit::Microsecond, tz))
                if from.is_numeric() || from.is_string() =>
            {
                ScalarUDF::from(Timestamp::try_new(
                    tz.as_ref().map(|_| Arc::clone(zone)),
                    !legacy,
                    false,
                )?)
                .call(vec![value])
            }
            (DataType::Date32 | DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_))) => {
                cast_timestamp_ntz_to_ltz(value, zone, legacy)
            }
            (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
                cast_timestamp_ltz_to_ntz(value, zone, legacy)
            }
            (DataType::Timestamp(TimeUnit::Microsecond, Some(_)), _) if to.is_numeric() => {
                // Spark casts the instant to epoch seconds, rounding down for integer targets.
                let micros = cast(value, DataType::Int64);
                let seconds = if to.is_integer() {
                    let negative_remainder =
                        (micros.clone() % lit(MICROS_PER_SECOND)).lt(lit(0_i64));
                    micros / lit(MICROS_PER_SECOND) - cast(negative_remainder, DataType::Int64)
                } else if to.is_decimal() {
                    cast(micros, DataType::Decimal128(19, 0))
                        * lit(ScalarValue::Decimal128(Some(1), 6, 6))
                } else {
                    cast(micros, DataType::Float64) / lit(MICROS_PER_SECOND as f64)
                };
                if legacy {
                    try_cast(seconds, to.clone())
                } else {
                    cast(seconds, to.clone())
                }
            }
            (DataType::Float32 | DataType::Float64, DataType::Decimal128(p, s)) => {
                ScalarUDF::from(FloatToDecimal::new(*p, *s, legacy)).call(vec![value])
            }
            (DataType::Decimal128(_, scale), _) if legacy && *scale > 6 && to.is_string() => {
                legacy_decimal_string(value, *scale)?
            }
            _ if to.is_string()
                && (from.is_nested()
                    || from.is_floating()
                    || matches!(from, DataType::Timestamp(_, _))) =>
            {
                ScalarUDF::from(ToUtf8::new().with_timezone(Some(Arc::clone(zone))))
                    .call(vec![value])
            }
            _ if from.is_string() && to.is_floating() => {
                // Java accepts an optional float or double suffix on numeric literals.
                let value = regexp_replace(value, lit(r"([0-9.])[dDfF]\s*$"), lit("${1}"), None);
                if legacy {
                    try_cast(value, to.clone())
                } else {
                    cast(value, to.clone())
                }
            }
            (_, DataType::Int8 | DataType::Int16 | DataType::Int32)
                if legacy && from.is_string() =>
            {
                let integer = ScalarUDF::from(CastStringToInt32::new()).call(vec![value]);
                try_cast(integer, to.clone())
            }
            (_, DataType::Int64) if legacy && from.is_string() => {
                // A missing integral part, as in "-.5", truncates to zero.
                let value = regexp_replace(
                    value,
                    lit(r"^\s*([+-]?)([0-9]*)\.[0-9]*\s*$"),
                    lit("${1}0${2}"),
                    None,
                );
                try_cast(value, to.clone())
            }
            _ if legacy && from.is_numeric() && to.is_decimal() => try_cast(value, to.clone()),
            _ if legacy && from.is_string() && (to.is_numeric() || to == &DataType::Boolean) => {
                try_cast(value, to.clone())
            }
            _ if legacy
                && to.is_signed_integer()
                && (from.is_signed_integer() || from.is_floating() || from.is_decimal()) =>
            {
                legacy_integer_assignment(value, from, to)?
            }
            _ => return Ok(None),
        };
        Ok(Some(result))
    }
    // SPDX-SnippetEnd
}

// Java BigDecimal.toString switches to scientific notation below 1E-6,
// preserving the scale, including trailing zeros and the scale of zero.
fn legacy_decimal_string(value: Expr, scale: i8) -> PlanResult<Expr> {
    let plain = cast(value, DataType::Utf8);
    let small = plain
        .clone()
        .like(lit("0.000000%"))
        .or(plain.clone().like(lit("-0.000000%")));
    let digits = regexp_replace(plain.clone(), lit(r"^-?0\.0*([0-9]+)$"), lit("$1"), None);
    let exponent = character_length(digits.clone()) - lit(i32::from(scale) + 1);
    let mantissa = regexp_replace(digits, lit(r"^([0-9])([0-9]+)$"), lit("$1.$2"), None);
    let sign = when(plain.clone().like(lit("-%")), lit("-")).otherwise(lit(""))?;
    let scientific = concat(vec![
        sign,
        mantissa,
        lit("E"),
        cast(exponent, DataType::Utf8),
    ]);
    Ok(when(small, scientific).otherwise(plain)?)
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Cast.scala#L1138-L1334
// Spark narrows floating point values to INT or BIGINT with saturation,
// then uses the low bits for narrower signed types.
fn legacy_integer_assignment(value: Expr, from: &DataType, to: &DataType) -> PlanResult<Expr> {
    let integer = if from.is_floating() {
        let (min, max) = if *to == DataType::Int64 {
            (i64::MIN, i64::MAX)
        } else {
            (i64::from(i32::MIN), i64::from(i32::MAX))
        };
        let value = cast(value, DataType::Float64);
        when(isnan(value.clone()), lit(0_i64))
            .when(value.clone().gt_eq(lit(max as f64)), lit(max))
            .when(value.clone().lt_eq(lit(min as f64)), lit(min))
            .otherwise(try_cast(value, DataType::Int64))?
    } else if matches!(from, DataType::Decimal128(p, s) if i16::from(*p) - i16::from(*s) >= 19) {
        // BigDecimal.longValue truncates towards zero and keeps the low 64 bits.
        let modulus = lit(ScalarValue::Decimal128(Some(1_i128 << 64), 20, 0));
        let whole = cast(trunc(vec![value]), DataType::Decimal128(38, 0));
        let rem = whole % modulus.clone();
        let signed = when(rem.clone().gt(lit(i64::MAX)), rem.clone() - modulus.clone())
            .when(rem.clone().lt(lit(i64::MIN)), rem.clone() + modulus)
            .otherwise(rem)?;
        cast(signed, DataType::Int64)
    } else {
        cast(value, DataType::Int64)
    };
    let shift = match to {
        DataType::Int8 => 56_i64,
        DataType::Int16 => 48,
        DataType::Int32 => 32,
        _ => return Ok(integer),
    };
    let signed = bitwise_shift_right(bitwise_shift_left(integer, lit(shift)), lit(shift));
    Ok(cast(signed, to.clone()))
}
// SPDX-SnippetEnd

/// Reject case-insensitive duplicate field names anywhere in `fields` (including nested
/// structs, lists, and maps) before by-name alignment collapses duplicates and silently
/// discards values.
pub(super) fn validate_no_duplicate_delta_fields(fields: &Fields) -> PlanResult<()> {
    let mut seen = std::collections::HashSet::with_capacity(fields.len());
    for field in fields {
        let key = spark_case_insensitive_name_key(field.name());
        if !seen.insert(key) {
            return Err(PlanError::analysis(format!(
                "[DELTA_DUPLICATE_COLUMNS_FOUND] Found duplicate column(s) in schema: {}",
                field.name()
            )));
        }
        if !is_variant_storage_field(field) {
            validate_no_duplicate_delta_fields_in_type(field.data_type())?;
        }
    }
    Ok(())
}

fn validate_no_duplicate_delta_fields_in_type(data_type: &DataType) -> PlanResult<()> {
    match data_type {
        DataType::Struct(children) => validate_no_duplicate_delta_fields(children),
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => {
            if !is_variant_storage_field(elem) {
                validate_no_duplicate_delta_fields_in_type(elem.data_type())?;
            }
            Ok(())
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(kv) = entries.data_type() {
                for child in kv {
                    if !is_variant_storage_field(child) {
                        validate_no_duplicate_delta_fields_in_type(child.data_type())?;
                    }
                }
            }
            Ok(())
        }
        DataType::Dictionary(_, value) => validate_no_duplicate_delta_fields_in_type(value),
        _ => Ok(()),
    }
}

/// Spark allows casting primitives, top-level NULL, Variant, and arrays of castable
/// non-VOID types to VARIANT; structs, maps, intervals, durations, and VOID elements are rejected.
fn can_cast_to_variant(field: &Field, in_list: bool) -> bool {
    if is_variant_storage_field(field) {
        return true;
    }
    match field.data_type() {
        DataType::Null => !in_list,
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(_, _)
        | DataType::Time32(_)
        | DataType::Time64(_) => true,
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => can_cast_to_variant(elem, true),
        DataType::Dictionary(_, value) => {
            can_cast_to_variant(&Field::new("", value.as_ref().clone(), true), in_list)
        }
        _ => false,
    }
}

// Preserve input order, types and nullability. Only field names change before
// the normal write path validates types and reorders by name.
fn layout_nested_type(
    source: &Field,
    target: &Field,
    by_name: bool,
    alignment: DeltaColumnAlignment,
) -> PlanResult<DataType> {
    let from = source.data_type();
    let to = target.data_type();
    if from == to || is_variant_storage_field(source) || is_variant_storage_field(target) {
        return Ok(from.clone());
    }
    let child = |s: &Field, t: &Field| -> PlanResult<Arc<Field>> {
        let data_type = layout_nested_type(s, t, by_name, alignment)?;
        Ok(Arc::new(
            s.clone().with_name(t.name()).with_data_type(data_type),
        ))
    };
    match (from, to) {
        (DataType::Struct(src), DataType::Struct(dst)) => {
            if !by_name && src.len() != dst.len() {
                return Err(PlanError::invalid(
                    "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Nested field count mismatch",
                ));
            }
            let mut names = std::collections::HashSet::new();
            let mut fields = Vec::with_capacity(src.len());
            for (i, s) in src.iter().enumerate() {
                let t = if by_name {
                    dst.iter()
                        .find(|t| spark_case_insensitive_name_eq(s.name(), t.name()))
                } else {
                    dst.get(i)
                };
                let Some(t) = t else {
                    if alignment == DeltaColumnAlignment::Expression {
                        fields.push(Arc::clone(s));
                        continue;
                    }
                    return Err(PlanError::invalid(format!(
                        "[DELTA_DATA_CHANGE_FALSE] Cannot add nested field `{}` with dataChange=false",
                        s.name()
                    )));
                };
                if !names.insert(t.name()) {
                    return Err(PlanError::invalid(format!(
                        "[DELTA_DUPLICATE_COLUMNS_FOUND] Duplicate nested field `{}`",
                        t.name()
                    )));
                }
                fields.push(child(s, t)?);
            }
            Ok(DataType::Struct(fields.into()))
        }
        (DataType::List(s), DataType::List(t) | DataType::LargeList(t)) => {
            Ok(DataType::List(child(s, t)?))
        }
        (DataType::LargeList(s), DataType::List(t) | DataType::LargeList(t)) => {
            Ok(DataType::LargeList(child(s, t)?))
        }
        (DataType::Map(s, sorted), DataType::Map(t, _)) => Ok(DataType::Map(child(s, t)?, *sorted)),
        _ => Ok(from.clone()),
    }
}

/// Construct the insertion type in source order. DataFusion struct casts
/// match by name and can discard extra fields, so check arity before casting.
pub(super) fn replace_matching_nested_type(
    target: &Field,
    source: &Field,
    column_match: &WriteColumnMatch,
    key: bool,
    cast_keys: bool,
    merge_schema: bool,
    widening: Option<&dyn LakeSource>,
) -> PlanResult<DataType> {
    let (target_type, source_type) = (target.data_type(), source.data_type());
    match (
        is_variant_storage_field(target),
        is_variant_storage_field(source),
    ) {
        // Keep Variant's storage field order (`value`, `metadata`) so positional
        // struct casts never swap them; downstream by-name alignment handles Variant.
        (true, true) => return Ok(source_type.clone()),
        (true, false) if !can_cast_to_variant(source, false) => {
            return Err(PlanError::analysis(format!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {source_type} to VARIANT for REPLACE USING or REPLACE ON"
            )));
        }
        (true, false) => return Ok(target_type.clone()),
        (false, true) if target_type.is_nested() => {
            return Err(PlanError::analysis(format!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast VARIANT to {target_type} for REPLACE USING or REPLACE ON"
            )));
        }
        (false, true) => return Ok(target_type.clone()),
        (false, false) => {}
    }
    let by_name = matches!(column_match, WriteColumnMatch::ByName);
    let child = |t: &Field, s: &Field| -> PlanResult<Arc<Field>> {
        let data_type = replace_matching_nested_type(
            t,
            s,
            column_match,
            key,
            cast_keys,
            merge_schema,
            widening,
        )?;
        let nullable = s.is_nullable() || t.is_nullable();
        let field = if is_variant_storage_field(t) != is_variant_storage_field(s) {
            t.clone().with_nullable(nullable).with_data_type(data_type)
        } else {
            s.clone()
                .with_name(t.name())
                .with_nullable(nullable)
                .with_data_type(data_type)
        };
        Ok(Arc::new(field))
    };
    match (target_type, source_type) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            if (!by_name || cast_keys) && right.len() < left.len() {
                return Err(PlanError::analysis(
                    "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough nested fields for REPLACE USING or REPLACE ON",
                ));
            }
            if key && left.len() != right.len() {
                return Err(PlanError::analysis(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot compare struct fields by position",
                ));
            }
            let fields = right
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    let t = if by_name {
                        left.iter()
                            .find(|t| spark_case_insensitive_name_eq(t.name(), s.name()))
                    } else {
                        left.get(i)
                    };
                    match t {
                        Some(t) => child(t, s),
                        None if merge_schema && !key => Ok(Arc::new(nullable_query_field(s))),
                        None => Err(PlanError::analysis(format!(
                            "[DELTA_METADATA_MISMATCH] Unexpected nested field `{}` for REPLACE USING or REPLACE ON",
                            s.name()
                        ))),
                    }
                })
                .collect::<PlanResult<Vec<_>>>()?;
            if by_name
                && cast_keys
                && left.iter().any(|t| {
                    !right
                        .iter()
                        .any(|s| spark_case_insensitive_name_eq(t.name(), s.name()))
                })
            {
                return Err(PlanError::analysis(
                    "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough nested fields for REPLACE USING or REPLACE ON",
                ));
            }
            if key
                && by_name
                && left.iter().zip(&fields).zip(right).any(|((l, post), pre)| {
                    !spark_case_insensitive_name_eq(l.name(), post.name())
                        && (!same_delta_positional_type(l.data_type(), post.data_type())
                            || (!cast_keys
                                && !same_delta_positional_type(l.data_type(), pre.data_type())))
                })
            {
                return Err(PlanError::analysis(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot compare struct fields by position",
                ));
            }
            Ok(DataType::Struct(fields.into()))
        }
        (DataType::List(t) | DataType::LargeList(t), DataType::List(s)) => {
            Ok(DataType::List(child(t, s)?))
        }
        (DataType::List(t) | DataType::LargeList(t), DataType::LargeList(s)) => {
            Ok(DataType::LargeList(child(t, s)?))
        }
        (DataType::Map(t, _), DataType::Map(s, sorted)) => Ok(DataType::Map(child(t, s)?, *sorted)),
        _ if by_name && merge_schema => Ok(source_type.clone()),
        _ if widening
            .is_some_and(|delta| delta.supports_type_widening(target_type, source_type)) =>
        {
            Ok(source_type.clone())
        }
        _ => Ok(target_type.clone()),
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/schema/SchemaUtils.scala#L219-L260
// Delta can drop untyped fields of structs, but cannot drop elements of arrays or maps.
pub(super) fn has_untyped_collection_element(data_type: &DataType, in_collection: bool) -> bool {
    match data_type {
        DataType::Null => in_collection,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| has_untyped_collection_element(field.data_type(), in_collection)),
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
            has_untyped_collection_element(f.data_type(), true)
        }
        _ => false,
    }
}
// SPDX-SnippetEnd

// Compare supplied fields by name. Missing struct children and additions
// are handled separately by dependency resolution and schema evolution.
fn delta_changed_field_paths(
    stored: &DataType,
    supplied: &DataType,
    path: &[String],
    changes: &mut Vec<Vec<String>>,
) {
    let mut descend = |name: &str, left: &Field, right: &Field| {
        let mut nested = path.to_vec();
        nested.push(name.to_string());
        delta_changed_field_paths(left.data_type(), right.data_type(), &nested, changes);
    };
    match (stored, supplied) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            for field in left {
                if let Some(other) = right.iter().find(|f| f.name() == field.name()) {
                    descend(field.name(), field, other);
                }
            }
        }
        (
            DataType::List(l) | DataType::LargeList(l),
            DataType::List(r) | DataType::LargeList(r),
        ) => descend("element", l, r),
        (DataType::Map(l, _), DataType::Map(r, _)) => {
            delta_changed_field_paths(l.data_type(), r.data_type(), path, changes)
        }
        _ if !same_delta_column_type(stored, supplied) => changes.push(path.to_vec()),
        _ => {}
    }
}

fn validate_delta_dependent_expression(
    expression: &str,
    changes: &[Vec<String>],
    columns: &[TableColumnStatus],
    error: &str,
) -> PlanResult<()> {
    let expr = parse_delta_generation_expr(expression)?;
    for path in changes {
        if let Some((root, _)) = path.split_first()
            && let Some(column) = columns.iter().find(|column| &column.name == root)
            && delta_expression_uses_path(&expr, &column.data_type, path)
        {
            return Err(PlanError::analysis(format!(
                "[{error}] Cannot change the type of column `{}` referenced by expression `{expression}`",
                path.join(".")
            )));
        }
    }
    Ok(())
}

// Follow a complete access before comparing paths. Inspecting the root of
// a[0].x separately would incorrectly treat a.element.y as a dependency.
fn delta_expression_uses_path(expr: &spec::Expr, root_type: &DataType, path: &[String]) -> bool {
    let Some((root, mut remaining)) = path.split_first() else {
        return false;
    };
    let references = |expr: &spec::Expr| delta_expression_uses_path(expr, root_type, path);
    let mut indexes = Vec::new();
    let mut current = expr;
    while let spec::Expr::UnresolvedExtractValue { child, extraction } = current {
        if references(extraction) {
            return true;
        }
        let name = match extraction.as_ref() {
            spec::Expr::Literal(spec::Literal::Utf8 { value }) => value.as_deref(),
            _ => None,
        };
        indexes.push((name, true));
        current = child;
    }
    let name = match current {
        spec::Expr::UnresolvedAttribute { name, .. } => name,
        spec::Expr::LambdaFunction {
            arguments,
            function,
        } => {
            let shadowed = arguments.iter().any(|arg| {
                arg.name
                    .parts()
                    .first()
                    .is_some_and(|id| spark_case_insensitive_name_eq(id.as_ref(), root))
            });
            return !shadowed && references(function);
        }
        _ => {
            let mut found = false;
            crate::resolver::query::visit_expression_children_in_scope(current, |child| {
                found = found || references(child);
            });
            return found;
        }
    };
    let Some((attribute, rest)) = name.parts().split_first() else {
        return false;
    };
    if !spark_case_insensitive_name_eq(attribute.as_ref(), root) {
        return false;
    }
    let mut data_type = root_type;
    let mut projected_arrays = 0;
    let fields = rest.iter().map(|id| (Some(id.as_ref()), false));
    for (name, subscript) in fields.chain(indexes.into_iter().rev()) {
        if subscript && projected_arrays > 0 {
            projected_arrays -= 1;
            continue;
        }
        // Array projection a.x[0] and indexing a[0].x reach the same field.
        if !subscript {
            while let DataType::List(field) | DataType::LargeList(field) = data_type {
                let Some((_, tail)) = remaining.split_first() else {
                    return true;
                };
                remaining = tail;
                data_type = field.data_type();
                projected_arrays += 1;
            }
        }
        let Some((part, tail)) = remaining.split_first() else {
            return true;
        };
        remaining = tail;
        match data_type {
            DataType::Struct(fields) => {
                if name.is_some_and(|name| !spark_case_insensitive_name_eq(part, name)) {
                    return false;
                }
                let Some(field) = fields.iter().find(|field| field.name() == part) else {
                    return true;
                };
                data_type = field.data_type();
            }
            DataType::List(field) | DataType::LargeList(field) => data_type = field.data_type(),
            DataType::Map(entries, _) => {
                // A map lookup reads the key and projects from the value.
                let DataType::Struct(fields) = entries.data_type() else {
                    return true;
                };
                let Some(value) = fields.get(1) else {
                    return true;
                };
                if value.name() != part {
                    return true;
                }
                data_type = value.data_type();
            }
            _ => return true,
        }
    }
    true
}

// Delta evaluates default and generation expressions first. It then drops
// NullType fields before evaluating CHECKs and supplied generated values.
// Bind those expressions to the cleaned schema without changing writer data.
pub(super) fn delta_constraint_schema(
    schema: &DFSchemaRef,
    state: &PlanResolverState,
) -> PlanResult<DFSchemaRef> {
    if state.config().omitted_struct_fields.is_none() {
        return Ok(Arc::clone(schema));
    }
    let mut fields = Vec::with_capacity(schema.fields().len());
    for (qualifier, field) in schema.iter() {
        if let Some(field) = delta_overwrite_field(field)? {
            fields.push((qualifier.cloned(), Arc::new(field)));
        }
    }
    Ok(Arc::new(DFSchema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )?))
}

// Delta drops NullType fields recursively. A struct must still contain
// at least one physical field, even if a sibling or default supplies data.
fn delta_overwrite_field(field: &Field) -> PlanResult<Option<Field>> {
    match field.data_type() {
        DataType::Null => Ok(None),
        DataType::Struct(fields) => {
            let mut children = Vec::new();
            for child in fields {
                if let Some(child) = delta_overwrite_field(child)? {
                    children.push(child);
                }
            }
            if children.is_empty() {
                return Err(PlanError::analysis(
                    "Cannot write a schema with an empty group",
                ));
            }
            Ok(Some(
                field
                    .clone()
                    .with_data_type(DataType::Struct(children.into())),
            ))
        }
        _ => Ok(Some(field.clone())),
    }
}

pub(super) fn compatible_delta_write_type(
    target: &Field,
    source: &Field,
    merge_schema: bool,
    widening: Option<&dyn LakeSource>,
) -> bool {
    let (target_type, source_type) = (target.data_type(), source.data_type());
    match (
        is_variant_storage_field(target),
        is_variant_storage_field(source),
    ) {
        (true, true) => return true,
        (true, false) => return source_type.is_null(),
        (false, true) => return false,
        (false, false) => {}
    }
    match (target_type, source_type) {
        (_, DataType::Null) => true,
        // Delta stores bytes, shorts, and integers as Parquet INT32.
        (DataType::Int16 | DataType::Int32, DataType::Int8)
        | (DataType::Int32, DataType::Int16) => true,
        (DataType::Struct(left), DataType::Struct(right)) => right.iter().all(|r| {
            left.iter()
                .find(|l| spark_case_insensitive_name_eq(l.name(), r.name()))
                .map_or(merge_schema, |l| {
                    compatible_delta_write_type(l, r, merge_schema, widening)
                })
        }),
        (
            DataType::List(l) | DataType::LargeList(l),
            DataType::List(r) | DataType::LargeList(r),
        )
        | (DataType::Map(l, _), DataType::Map(r, _)) => {
            compatible_delta_write_type(l, r, merge_schema, widening)
        }
        _ => {
            target_type.equals_datatype(source_type)
                || same_delta_column_type(target_type, source_type)
                || widening
                    .is_some_and(|delta| delta.supports_type_widening(target_type, source_type))
        }
    }
}

fn same_delta_positional_type(expected: &DataType, actual: &DataType) -> bool {
    match (expected, actual) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    same_delta_positional_type(left.data_type(), right.data_type())
                })
        }
        (
            DataType::List(left) | DataType::LargeList(left),
            DataType::List(right) | DataType::LargeList(right),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            same_delta_positional_type(left.data_type(), right.data_type())
        }
        (
            DataType::Timestamp(left_unit, left_zone),
            DataType::Timestamp(right_unit, right_zone),
        ) => left_unit == right_unit && left_zone.is_some() == right_zone.is_some(),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        _ => expected == actual,
    }
}

fn same_delta_column_type(expected: &DataType, actual: &DataType) -> bool {
    match (expected, actual) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    left.name() == right.name()
                        && same_delta_column_type(left.data_type(), right.data_type())
                })
        }
        (
            DataType::List(left) | DataType::LargeList(left),
            DataType::List(right) | DataType::LargeList(right),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            same_delta_column_type(left.data_type(), right.data_type())
        }
        (
            DataType::Timestamp(left_unit, left_zone),
            DataType::Timestamp(right_unit, right_zone),
        ) => left_unit == right_unit && left_zone.is_some() == right_zone.is_some(),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        _ => expected == actual,
    }
}

fn delta_check_constraints_from_option_layers(
    options: &[OptionLayer],
) -> Vec<DeltaCheckConstraint> {
    let mut constraints = Vec::new();
    for layer in options {
        match layer {
            OptionLayer::OptionList { items } | OptionLayer::TablePropertyList { items } => {
                upsert_delta_check_constraints(&mut constraints, items);
            }
            _ => {}
        }
    }
    constraints.sort_by_key(|a| a.name.to_lowercase());
    constraints
}

fn delta_check_constraints_from_properties(
    properties: &[(String, String)],
) -> Vec<DeltaCheckConstraint> {
    let mut constraints = Vec::new();
    upsert_delta_check_constraints(&mut constraints, properties);
    constraints.sort_by_key(|a| a.name.to_lowercase());
    constraints
}

fn delta_constraints_from_schema_and_properties<'a>(
    fields: impl IntoIterator<Item = &'a Field>,
    properties: &[(String, String)],
) -> PlanResult<Vec<DeltaCheckConstraint>> {
    let mut constraints = Vec::new();
    for field in fields {
        collect_field_delta_constraints(field, &[], &mut constraints)?;
    }
    constraints.extend(delta_check_constraints_from_properties(properties));
    constraints.sort_by_key(|c| {
        let tier = match c.violation {
            DeltaConstraintViolation::NotNull { .. } => 0u8,
            DeltaConstraintViolation::Invariant { .. } => 1u8,
            DeltaConstraintViolation::Check => 2u8,
            DeltaConstraintViolation::ReplaceWhere => 3u8,
        };
        (tier, c.name.to_lowercase())
    });
    Ok(constraints)
}

fn collect_field_delta_constraints(
    field: &Field,
    ancestors: &[&str],
    out: &mut Vec<DeltaCheckConstraint>,
) -> PlanResult<()> {
    let mut path = Vec::with_capacity(ancestors.len() + 1);
    path.extend_from_slice(ancestors);
    path.push(field.name().as_str());
    let display_path = path.join(".");
    let quoted_sql_path = path
        .iter()
        .map(|segment| quote_delta_identifier(segment))
        .collect::<Vec<_>>()
        .join(".");

    if !field.is_nullable() {
        out.push(DeltaCheckConstraint {
            name: format!("{display_path} not null"),
            expression: format!("{quoted_sql_path} IS NOT NULL"),
            violation: DeltaConstraintViolation::NotNull {
                column: display_path.clone(),
            },
        });
    }
    if let Some(inv_sql) = delta_invariant_expression(field, &display_path)? {
        out.push(DeltaCheckConstraint {
            name: format!("{display_path} invariant"),
            expression: inv_sql,
            violation: DeltaConstraintViolation::Invariant {
                column: display_path.clone(),
            },
        });
    }
    if !is_variant_storage_field(field)
        && let DataType::Struct(children) = field.data_type()
    {
        for child in children {
            collect_field_delta_constraints(child.as_ref(), &path, out)?;
        }
    }
    Ok(())
}

fn upsert_delta_check_constraints(
    constraints: &mut Vec<DeltaCheckConstraint>,
    properties: &[(String, String)],
) {
    for (key, value) in properties {
        let Some(name) = strip_delta_check_constraint_prefix(key) else {
            continue;
        };
        if let Some(existing) = constraints
            .iter_mut()
            .find(|constraint| delta_constraint_names_equal(&constraint.name, name))
        {
            existing.name = name.to_string();
            existing.expression = value.clone();
            existing.violation = DeltaConstraintViolation::Check;
        } else {
            constraints.push(DeltaCheckConstraint {
                name: name.to_string(),
                expression: value.clone(),
                violation: DeltaConstraintViolation::Check,
            });
        }
    }
}

fn delta_constraint_names_equal(left: &str, right: &str) -> bool {
    left.to_lowercase() == right.to_lowercase()
}

fn strip_delta_check_constraint_prefix(key: &str) -> Option<&str> {
    if key.len() <= DELTA_CHECK_CONSTRAINT_PREFIX.len() {
        return None;
    }
    let prefix = key.get(..DELTA_CHECK_CONSTRAINT_PREFIX.len())?;
    if !prefix.eq_ignore_ascii_case(DELTA_CHECK_CONSTRAINT_PREFIX) {
        return None;
    }
    let name = key.get(DELTA_CHECK_CONSTRAINT_PREFIX.len()..)?;
    (!name.is_empty()).then_some(name)
}

fn is_delta_format(format: &str) -> bool {
    format.eq_ignore_ascii_case(DELTA_FORMAT)
}

fn delta_constraint_property_mutation_key(operation: &spec::AlterTableOperation) -> Option<&str> {
    match operation {
        spec::AlterTableOperation::SetTableProperties { properties } => properties
            .iter()
            .map(|(key, _)| key.as_str())
            .find(|key| strip_delta_check_constraint_prefix(key).is_some()),
        spec::AlterTableOperation::UnsetTableProperties { keys, .. } => keys
            .iter()
            .map(|key| key.as_str())
            .find(|key| strip_delta_check_constraint_prefix(key).is_some()),
        _ => None,
    }
}

fn quote_delta_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn extract_raw_delta_invariant_metadata(
    field: &Field,
    display_path: &str,
) -> PlanResult<Option<String>> {
    if let Some(raw) = field.metadata().get(DELTA_INVARIANTS_METADATA_KEY) {
        return Ok(Some(raw.clone()));
    }
    let Some(spark_json) = field.metadata().get(SPARK_METADATA_JSON_KEY) else {
        return Ok(None);
    };
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(spark_json)
    else {
        return Ok(None);
    };
    let Some(value) = map.get(DELTA_INVARIANTS_METADATA_KEY) else {
        return Ok(None);
    };
    match value {
        serde_json::Value::String(raw) => Ok(Some(raw.clone())),
        other => Err(PlanError::invalid(format!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {other}"
        ))),
    }
}

fn delta_invariant_expression(field: &Field, display_path: &str) -> PlanResult<Option<String>> {
    let Some(raw) = extract_raw_delta_invariant_metadata(field, display_path)? else {
        return Ok(None);
    };
    let unrecognized = || {
        PlanError::invalid(format!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {raw}"
        ))
    };
    let parsed: serde_json::Value = serde_json::from_str(&raw).map_err(|_| unrecognized())?;
    let serde_json::Value::Object(outer) = parsed else {
        return Err(unrecognized());
    };
    if outer.len() != 1 {
        return Err(unrecognized());
    }
    let Some(serde_json::Value::Object(inner)) = outer.get("expression") else {
        return Err(unrecognized());
    };
    if inner.len() != 1 {
        return Err(unrecognized());
    }
    let Some(serde_json::Value::String(sql)) = inner.get("expression") else {
        return Err(unrecognized());
    };
    if sql.trim().is_empty() {
        return Err(unrecognized());
    }
    Ok(Some(sql.clone()))
}

pub(super) fn parse_delta_generation_expr(gen_expr_str: &str) -> PlanResult<spec::Expr> {
    let ast_expr = sail_sql_analyzer::parser::parse_expression(gen_expr_str).map_err(|e| {
        PlanError::invalid(format!(
            "failed to parse generation expression `{gen_expr_str}`: {e}"
        ))
    })?;
    sail_sql_analyzer::expression::from_ast_expression(ast_expr).map_err(|e| {
        PlanError::invalid(format!(
            "failed to analyze generation expression `{gen_expr_str}`: {e}"
        ))
    })
}

fn is_catalog_managed_property(key: &str, value: &str) -> bool {
    (key.eq_ignore_ascii_case("delta.feature.catalogManaged")
        || key.eq_ignore_ascii_case("delta.feature.catalogOwned")
        || key.eq_ignore_ascii_case("delta.feature.catalogOwned-preview"))
        && value.trim().eq_ignore_ascii_case("supported")
}

fn parse_delta_check_constraint_expr(name: &str, expression: &str) -> PlanResult<spec::Expr> {
    let ast_expr = sail_sql_analyzer::parser::parse_expression(expression).map_err(|e| {
        PlanError::invalid(format!(
            "failed to parse Delta CHECK constraint `{name}` expression `{expression}`: {e}"
        ))
    })?;
    sail_sql_analyzer::expression::from_ast_expression(ast_expr).map_err(|e| {
        PlanError::invalid(format!(
            "failed to analyze Delta CHECK constraint `{name}` expression `{expression}`: {e}"
        ))
    })
}

/// Delta Lake normalizes empty string partition values (`""`) to `NULL` when writing Hive-style
/// partition paths. Rewrite references to string partition columns inside CHECK constraint
/// expressions so constraints evaluate against the normalized value that will actually be
/// committed.
fn rewrite_expr_for_string_partition_normalization(
    expr: Expr,
    schema: &DFSchemaRef,
    partition_columns: &[String],
    case_sensitive: bool,
    state: &PlanResolverState,
) -> PlanResult<Expr> {
    if partition_columns.is_empty() {
        return Ok(expr);
    }
    let transformed = expr.transform_up(|node| {
        let Expr::Column(ref column) = node else {
            return Ok(Transformed::no(node));
        };
        let Ok(index) = schema.index_of_column(column) else {
            return Ok(Transformed::no(node));
        };
        let field = schema.field(index);
        let empty_lit = match field.data_type() {
            DataType::Utf8 => lit(ScalarValue::Utf8(Some(String::new()))),
            DataType::LargeUtf8 => lit(ScalarValue::LargeUtf8(Some(String::new()))),
            DataType::Utf8View => lit(ScalarValue::Utf8View(Some(String::new()))),
            _ => return Ok(Transformed::no(node)),
        };
        let logical_name = state
            .get_field_info(field.name())
            .ok()
            .map(|info| info.name().to_string())
            .unwrap_or_else(|| field.name().clone());
        let is_partition = partition_columns.iter().any(|part| {
            if case_sensitive {
                part == &logical_name
            } else {
                part.eq_ignore_ascii_case(&logical_name)
            }
        });
        if !is_partition {
            return Ok(Transformed::no(node));
        }
        let null_lit = lit(ScalarValue::try_from(field.data_type())?);
        let normalized = when(node.clone().eq(empty_lit), null_lit).otherwise(node)?;
        Ok(Transformed::yes(normalized))
    })?;
    Ok(transformed.data)
}
