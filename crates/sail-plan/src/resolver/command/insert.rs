// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, cast, col, lit};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::datetime::parse::{
    TimestampParseOptions, evaluate_special_timestamp, parse_iso_timestamp_ticks,
    parse_timestamp_string,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec;
use sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    PartitionTransform, TableColumnStatus, TableKind, TemporaryViewSource,
};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, SourceInfo, find_path_in_options,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::time_zone::effective_query_start_utc_micros;
use sail_data_source::listing::{cast_catalog_partition_value, cast_interval_partition_value};

use crate::config::{DefaultTimestampType, StoreAssignmentPolicy};
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::command::write::{
    TableInfo, WriteColumnMatch, WriteMode, WritePlanBuilder, WriteTarget,
};
use crate::resolver::state::PlanResolverState;

pub(super) enum StaticPartitionOperation {
    Insert,
    Truncate,
}

fn parse_partition_timestamp(
    value: &str,
    default_tz: Option<&SparkTimeZone>,
    now_utc_micros: i64,
) -> datafusion_common::Result<i64> {
    let is_ltz = default_tz.is_some();
    let zone = default_tz.unwrap_or(&SparkTimeZone::FixedOffset(0));
    if let Some(micros) =
        evaluate_special_timestamp(value, zone, now_utc_micros, is_ltz, TimeUnit::Microsecond)
    {
        return Ok(micros);
    }
    parse_iso_timestamp_ticks(
        value,
        TimeUnit::Microsecond,
        is_ltz,
        zone,
        TimestampParseOptions {
            allow_tz_for_ntz: true,
            allow_just_time: is_ltz,
            now_utc_micros: Some(now_utc_micros),
            ..Default::default()
        },
    )
    .map_err(|_| {
        datafusion_common::exec_datafusion_err!(
            "[CANNOT_PARSE_TIMESTAMP] invalid timestamp: '{value}'"
        )
    })
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_insert_overwrite_directory(
        &self,
        input: spec::QueryPlan,
        // TODO: `local` is ignored for now since the object store can be inferred from
        //   the URL scheme in `location`. But we may want to validate it in the future
        //   and return an error if `local` does not match the type of `location`.
        _local: bool,
        location: Option<String>,
        file_format: Option<spec::TableFileFormat>,
        row_format: Option<spec::TableRowFormat>,
        options: Vec<(String, String)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let Some(location) = location else {
            return Err(PlanError::invalid(
                "missing location for INSERT OVERWRITE DIRECTORY",
            ));
        };
        if row_format.is_some() {
            return Err(PlanError::todo("row format for INSERT OVERWRITE DIRECTORY"));
        }
        let format = match file_format {
            Some(spec::TableFileFormat::General { format }) => format,
            Some(spec::TableFileFormat::Table { .. }) => {
                return Err(PlanError::todo(
                    "table file format for INSERT OVERWRITE DIRECTORY",
                ));
            }
            None => {
                return Err(PlanError::invalid(
                    "missing file format for INSERT OVERWRITE DIRECTORY",
                ));
            }
        };
        let builder = WritePlanBuilder::new()
            .with_sql_insert()
            .with_mode(WriteMode::Replace {
                error_if_absent: false,
            })
            .with_target(WriteTarget::DataSource)
            .with_format(format)
            .with_options(options)
            .with_options(vec![("path".to_string(), location)]);
        let input = self.resolve_write_input(input, state).await?;
        self.resolve_write_with_builder(input, builder, state).await
    }

    pub(super) async fn resolve_command_insert_into(
        &self,
        input: spec::QueryPlan,
        table: spec::ObjectName,
        mode: spec::InsertMode,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        if_not_exists: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::InsertMode;

        if if_not_exists {
            return Err(PlanError::todo(
                "INSERT INTO ... IF NOT EXISTS is not supported",
            ));
        }

        let is_by_name = matches!(
            &mode,
            InsertMode::InsertByName { .. }
                | InsertMode::ReplaceOn { by_name: true, .. }
                | InsertMode::ReplaceUsing { by_name: true, .. }
        );
        let input = if matches!(&mode, InsertMode::ReplaceOn { by_name: false, .. }) {
            self.resolve_query_plan(input, state).await?
        } else if !is_by_name {
            let resolved = self.resolve_query_plan(input, state).await?;
            let fields = Self::get_field_names(resolved.schema(), state)?;
            let mut seen = HashSet::with_capacity(fields.len());
            if fields.iter().all(|f| seen.insert(f.as_str())) {
                sail_common_datafusion::rename::logical_plan::rename_logical_plan(
                    resolved, &fields,
                )?
            } else {
                resolved
            }
        } else {
            self.resolve_write_input(input, state).await?
        };

        let (mode, column_match) = match mode {
            InsertMode::InsertByPosition { overwrite } => (
                Self::insert_write_mode(overwrite),
                WriteColumnMatch::ByPosition,
            ),
            InsertMode::InsertByName { overwrite } => {
                (Self::insert_write_mode(overwrite), WriteColumnMatch::ByName)
            }
            InsertMode::InsertByColumns { columns, overwrite } => (
                Self::insert_write_mode(overwrite),
                WriteColumnMatch::ByColumns { columns },
            ),
            InsertMode::ReplaceOn {
                condition,
                target_alias,
                by_name,
            } => (
                WriteMode::ReplaceOn(super::write::ReplaceOn::Unresolved {
                    condition,
                    target_alias: target_alias.map(String::from),
                }),
                if by_name {
                    WriteColumnMatch::ByName
                } else {
                    WriteColumnMatch::ByPosition
                },
            ),
            InsertMode::ReplaceUsing { columns, by_name } => (
                WriteMode::ReplaceUsing {
                    columns: columns.into_iter().map(String::from).collect(),
                    source_keys: vec![],
                },
                if by_name {
                    WriteColumnMatch::ByName
                } else {
                    WriteColumnMatch::ByPosition
                },
            ),
            InsertMode::Replace { condition } => (
                WriteMode::TruncateIf { condition },
                WriteColumnMatch::ByPosition,
            ),
        };

        // A temporary view created with `USING` is backed by a data source.
        // `INSERT INTO/OVERWRITE` writes to the same location, as Spark treats it as a table.
        if let Some((source, columns)) = self
            .resolve_temporary_view_insert_target(&table, !partition.is_empty())
            .await?
        {
            return Box::pin(self.resolve_insert_into_temporary_view(
                input,
                source,
                columns,
                mode,
                column_match,
                state,
            ))
            .await;
        }

        let manager = self.ctx.extension::<CatalogManager>()?;
        if let Some(path) = manager.delta_table_path(table.parts()).await? {
            return Box::pin(self.resolve_insert_into_delta_path(
                input,
                path,
                mode,
                partition,
                column_match,
                WritePlanBuilder::new().with_sql_insert(),
                state,
            ))
            .await;
        }

        let builder = WritePlanBuilder::new()
            .with_sql_insert()
            .with_mode(mode)
            .with_insert_partition(partition)
            .with_target(WriteTarget::Table {
                table,
                column_match,
            });
        Box::pin(self.resolve_write_with_builder(input, builder, state)).await
    }

    pub(super) async fn resolve_insert_partition(
        &self,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<BTreeMap<String, ScalarValue>> {
        let mut values = BTreeMap::new();
        if partition.is_empty() {
            return Ok(values);
        }
        let is_delta = info.format.eq_ignore_ascii_case("delta");
        let is_listing = !is_delta
            && self
                .ctx
                .extension::<DataSourceRegistry>()?
                .get_data_source_if_registered(&info.format)?
                .is_some_and(|source| source.supports_registered_partitions());
        if !is_delta && !is_listing {
            return Err(PlanError::todo("PARTITION for write"));
        }
        if is_listing && info.partition_by.is_empty() {
            return Err(PlanError::analysis(
                "PARTITION clause is not allowed for a non-partitioned table",
            ));
        }
        let mut seen = HashSet::new();
        for (name, value) in partition {
            let name = name.as_ref();
            let resolved = info.partition_by.iter().position(|field| {
                matches!(field.transform, None | Some(PartitionTransform::Identity))
                    && if self.config.case_sensitive {
                        field.column == name
                    } else {
                        spark_case_insensitive_name_eq(&field.column, name)
                    }
            });
            let Some(index) = resolved else {
                return Err(PlanError::analysis(format!(
                    "PARTITION clause cannot contain the non-partition column: {name}"
                )));
            };
            if !seen.insert(index) {
                return Err(PlanError::analysis(format!(
                    "duplicate partition column: {name}"
                )));
            }
            if let Some(value) = value {
                let name = &info.partition_by[index].column;
                let field = info
                    .columns
                    .iter()
                    .find(|column| &column.name == name)
                    .ok_or_else(|| {
                        PlanError::internal(format!(
                            "partition column missing from table schema: {name}"
                        ))
                    })?;
                let value = self
                    .resolve_static_partition_value(
                        value,
                        &field.field(),
                        is_listing,
                        StaticPartitionOperation::Insert,
                        state,
                    )
                    .await?;
                values.insert(name.clone(), value);
            }
        }
        if is_listing {
            if seen.len() != info.partition_by.len() {
                return Err(PlanError::analysis(format!(
                    "PARTITION clause must specify all {} partition columns, got {}",
                    info.partition_by.len(),
                    seen.len()
                )));
            }
            let mut saw_dynamic = false;
            for field in &info.partition_by {
                if values.contains_key(&field.column) {
                    if saw_dynamic {
                        return Err(PlanError::analysis(format!(
                            "static partition column {} cannot follow a dynamic partition column",
                            field.column
                        )));
                    }
                } else {
                    saw_dynamic = true;
                }
            }
        }
        Ok(values)
    }

    // Spark parses partition specs as strings before applying command-specific coercion.
    pub(super) async fn resolve_partition_literal(
        &self,
        value: spec::Expr,
        field: &arrow_schema::Field,
        state: &mut PlanResolverState,
    ) -> PlanResult<ScalarValue> {
        let value = match value {
            spec::Expr::UnresolvedTimestamp {
                value,
                timestamp_type,
            } => {
                let timestamp_type = match timestamp_type {
                    spec::TimestampType::Configured
                        if parse_timestamp_string(&value)
                            .is_some_and(|parsed| parsed.timezone.is_some()) =>
                    {
                        spec::TimestampType::WithLocalTimeZone
                    }
                    other => other,
                };
                let is_ltz = match timestamp_type {
                    spec::TimestampType::WithLocalTimeZone => true,
                    spec::TimestampType::WithoutTimeZone => false,
                    spec::TimestampType::Configured => matches!(
                        self.config.default_timestamp_type,
                        DefaultTimestampType::TimestampLtz
                    ),
                };
                let parse_tz = is_ltz.then_some(&self.config.spark_timezone);
                let now_us =
                    effective_query_start_utc_micros(self.query_config_options()?.as_ref(), None);
                let micros = parse_partition_timestamp(&value, parse_tz, now_us)?;
                spec::Expr::Literal(spec::Literal::TimestampMicrosecond {
                    microseconds: Some(micros),
                    timestamp_type,
                })
            }
            spec::Expr::Literal(_)
            | spec::Expr::UnresolvedDate { .. }
            | spec::Expr::UnresolvedTime { .. } => value,
            spec::Expr::UnresolvedFunction(ref f)
                if matches!(f.function_name.parts(), [op] if matches!(op.as_ref(), "+" | "-"))
                    && matches!(f.arguments.as_slice(), [spec::Expr::Literal(_)]) =>
            {
                value
            }
            _ => {
                return Err(PlanError::analysis(format!(
                    "static partition {} requires a literal",
                    field.name()
                )));
            }
        };
        let schema = Arc::new(DFSchema::empty());
        let value = spec::Expr::Cast {
            expr: Box::new(value),
            cast_to_type: spec::DataType::Utf8,
            naming: spec::CastNaming::Cast,
            is_try: false,
        };
        let expr = self.resolve_expression(value, &schema, state).await?;
        self.evaluate_constant_expr(expr, &schema)
    }

    pub(super) async fn resolve_static_partition_value(
        &self,
        value: spec::Expr,
        field: &arrow_schema::Field,
        is_listing: bool,
        operation: StaticPartitionOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<ScalarValue> {
        let value = self.resolve_partition_literal(value, field, state).await?;
        let schema = Arc::new(DFSchema::empty());
        if is_listing && value.try_as_str() == Some(Some("")) {
            return Err(PlanError::analysis(format!(
                "static partition column {} cannot have an empty string value",
                field.name()
            )));
        }
        let legacy = self.config.store_assignment_policy == StoreAssignmentPolicy::Legacy;
        let truncate = matches!(operation, StaticPartitionOperation::Truncate);
        // Arrow can read a bare number as a time or an invalid decimal exponent as
        // zero. Use Spark's partition casts for TRUNCATE under every policy.
        // INSERT already uses these casts for boolean and floating-point literals.
        let use_catalog_cast = |ty: &DataType| {
            matches!(
                ty,
                DataType::Boolean | DataType::Float32 | DataType::Float64
            ) || (truncate
                && (ty.is_signed_integer()
                    || ty.is_decimal()
                    || matches!(
                        ty,
                        DataType::Date32
                            | DataType::Time32(_)
                            | DataType::Time64(_)
                            | DataType::Timestamp(_, _)
                    )))
        };
        let (value, parsed_from_string) = match (field.data_type(), value) {
            // A quoted SQL literal is distinct from a catalog's encoded NULL marker.
            (ty, ScalarValue::Utf8(Some(text)))
                if text != DEFAULT_PARTITION_NAME && use_catalog_cast(ty) =>
            {
                (
                    cast_catalog_partition_value(text, ty, !legacy, &self.config.session_timezone)?,
                    true,
                )
            }
            (
                DataType::Interval(IntervalUnit::YearMonth)
                | DataType::Duration(TimeUnit::Microsecond),
                ScalarValue::Utf8(Some(text)),
            ) if truncate && text != DEFAULT_PARTITION_NAME => {
                // The declared interval qualifier determines the unit of a bare number.
                (cast_interval_partition_value(&text, field)?, true)
            }
            (DataType::Timestamp(_, zone), ScalarValue::Utf8(Some(text))) => {
                let timezone = zone.as_ref().map(|_| &self.config.spark_timezone);
                let canonical_zone = zone.as_ref().map(|_| Arc::from("UTC"));
                let now_us =
                    effective_query_start_utc_micros(self.query_config_options()?.as_ref(), None);
                (
                    ScalarValue::TimestampMicrosecond(
                        Some(parse_partition_timestamp(&text, timezone, now_us)?),
                        canonical_zone,
                    ),
                    true,
                )
            }
            (DataType::Date32, ScalarValue::Utf8(Some(text))) => {
                let date_expr = cast(lit(text), DataType::Date32);
                (self.evaluate_constant_expr(date_expr, &schema)?, true)
            }
            (_, value) => (value, false),
        };
        let expr = if parsed_from_string && !sail_common_datafusion::uuid::contains_uuid(field) {
            let lit_field = arrow_schema::Field::new("lit", value.data_type(), value.is_null());
            sail_common_datafusion::metadata::cast_expr_to_field(lit(value), &lit_field, field)
        } else {
            self.cast_to_column(lit(value), field, &schema)?
        };
        self.evaluate_constant_expr(expr, &schema)
    }

    /// Bind query columns against the target with static columns omitted, then
    /// supply the partition literals through the usual INSERT column mapping.
    pub(super) fn add_static_partition_columns(
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
        values: &BTreeMap<String, ScalarValue>,
    ) -> PlanResult<(LogicalPlan, WriteColumnMatch)> {
        let input_columns = input.schema().columns();
        let mut columns: Vec<spec::Identifier> = match &column_match {
            WriteColumnMatch::ByPosition => {
                let remaining = info
                    .columns
                    .iter()
                    .filter(|c| !values.contains_key(&c.name));
                let full_width = input_columns.len() == remaining.clone().count();
                remaining
                    .filter(|c| full_width || !info.column_is_omittable(c, &column_match))
                    .map(|c| c.name.clone().into())
                    .collect()
            }
            WriteColumnMatch::ByName => input_columns
                .iter()
                .map(|c| c.name.clone().into())
                .collect(),
            WriteColumnMatch::ByColumns { columns } => columns.clone(),
        };
        if columns.len() != input_columns.len() {
            return Err(PlanError::analysis(format!(
                "INSERT has {} input columns for {} specified target columns",
                input_columns.len(),
                columns.len()
            )));
        }
        if let Some(name) = columns.iter().find(|c| {
            values
                .keys()
                .any(|name| spark_case_insensitive_name_eq(name, c.as_ref()))
        }) {
            return Err(PlanError::analysis(format!(
                "static partition column {} also specified in INSERT input",
                name.as_ref()
            )));
        }
        let mut projection = input_columns
            .into_iter()
            .zip(&columns)
            .map(|(column, name)| col(column).alias(name.as_ref()))
            .collect::<Vec<_>>();
        for (name, value) in values {
            // Delta writes empty string partition keys as NULL. Static overwrite
            // still checks the written rows against the original partition literal.
            let value = if value.try_as_str() == Some(Some("")) {
                ScalarValue::try_from(value.data_type())?
            } else {
                value.clone()
            };
            projection.push(lit(value).alias(name));
            columns.push(name.clone().into());
        }
        let input = LogicalPlanBuilder::new(input)
            .project(projection)?
            .build()?;
        Ok((input, WriteColumnMatch::ByColumns { columns }))
    }

    pub(super) fn static_partition_predicate(
        values: BTreeMap<String, ScalarValue>,
    ) -> Option<Expr> {
        values
            .into_iter()
            .map(|(name, value)| {
                let column = col(Column::from_name(name));
                if value.is_null() {
                    column.is_null()
                } else {
                    column.eq(lit(value))
                }
            })
            .reduce(Expr::and)
    }

    /// Maps the `OVERWRITE` flag of an `INSERT` statement to the write mode for
    /// a target that is required to already exist.
    fn insert_write_mode(overwrite: bool) -> WriteMode {
        if overwrite {
            WriteMode::Truncate
        } else {
            WriteMode::Append {
                error_if_absent: true,
            }
        }
    }

    /// Resolves the data source backing an `INSERT` target when the target is a
    /// (global) temporary view created with `USING`. Returns `None` when the
    /// target is not such a view, so the caller falls back to the table path.
    async fn resolve_temporary_view_insert_target(
        &self,
        table: &spec::ObjectName,
        has_partition_clause: bool,
    ) -> PlanResult<Option<(TemporaryViewSource, Vec<TableColumnStatus>)>> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let status = match manager.find_temporary_view(table.parts()).await {
            Ok(Some(status)) => status,
            Ok(None) | Err(CatalogError::NotFound(_, _)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match status.kind {
            TableKind::TemporaryView {
                source, columns, ..
            }
            | TableKind::GlobalTemporaryView {
                source, columns, ..
            } => {
                if has_partition_clause {
                    return Err(PlanError::unsupported(
                        "PARTITION for writes to temporary views",
                    ));
                }
                Ok(source.map(|source| (source, columns)))
            }
            _ => Ok(None),
        }
    }

    /// Builds the write plan for `INSERT` into a data source temporary view.
    /// The input columns are first conformed to the view schema (so the written
    /// files carry the view's column names and types), then written to the data
    /// source location carried in the view options.
    async fn resolve_insert_into_temporary_view(
        &self,
        input: LogicalPlan,
        source: TemporaryViewSource,
        columns: Vec<TableColumnStatus>,
        mode: WriteMode,
        column_match: WriteColumnMatch,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let TemporaryViewSource { format, options } = source;
        if mode.is_replace_matching() {
            let operation = if matches!(mode, WriteMode::ReplaceOn(_)) {
                "REPLACE ON"
            } else {
                "REPLACE USING"
            };
            if !format.eq_ignore_ascii_case("delta") {
                return Err(PlanError::unsupported(format!(
                    "{operation} requires a Delta table"
                )));
            }
            let option_layers = [OptionLayer::OptionList {
                items: options.clone(),
            }];
            let Some(path) = find_path_in_options(&option_layers) else {
                return Err(PlanError::invalid(format!(
                    "missing path for Delta temporary view {operation}"
                )));
            };
            let builder = WritePlanBuilder::new()
                .with_sql_insert()
                .with_options(options);
            return Box::pin(self.resolve_insert_into_delta_path(
                input,
                &path,
                mode,
                vec![],
                column_match,
                builder,
                state,
            ))
            .await;
        }
        let info = TableInfo {
            catalog_table: None,
            lakehouse_table: None,
            columns,
            default_values: Default::default(),
            location: None,
            format: format.clone(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            properties: vec![],
            write_options: vec![],
        };
        let tracked = Self::omitted_identity_columns(&input, &column_match, &info)?;
        let input = Box::pin(self.rewrite_write_input(input, column_match, &info, state)).await?;
        let builder = WritePlanBuilder::new()
            .with_identity_columns_to_track(tracked)
            .with_sql_insert()
            .with_mode(mode)
            .with_target(WriteTarget::DataSource)
            .with_format(format)
            .with_options(options);
        Box::pin(self.resolve_write_with_builder(input, builder, state)).await
    }

    pub(super) async fn resolve_insert_into_delta_path(
        &self,
        input: LogicalPlan,
        path: &str,
        mode: WriteMode,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        column_match: WriteColumnMatch,
        builder: WritePlanBuilder,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let lake_source = registry.get_lake_source("delta")?;
        let metadata = lake_source
            .infer_metadata(
                &self.ctx.state(),
                SourceInfo {
                    paths: vec![path.to_string()],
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
            .map_err(|e| {
                PlanError::invalid(format!(
                    "failed to infer metadata for Delta path `{path}`: {e}"
                ))
            })?;
        let columns = Self::table_columns_from_format_schema(metadata.schema.as_ref());
        let mut default_values = std::collections::HashMap::new();
        for field in metadata.schema.fields() {
            if let Some(value) = ColumnFeatures::from_field(field).current_default_value()? {
                default_values.insert(field.name().clone(), value);
            }
        }
        let partition_by = metadata.partition_by.unwrap_or_default();
        let info = TableInfo {
            catalog_table: None,
            lakehouse_table: None,
            columns,
            default_values,
            location: Some(path.to_string()),
            format: "delta".to_string(),
            partition_by: partition_by.clone(),
            sort_by: vec![],
            bucket_by: None,
            properties: metadata.properties.clone(),
            write_options: vec![],
        };
        let mode = self.resolve_delta_layout_mode(mode, &info, &builder.options)?;
        let use_session_overwrite_mode =
            self.config.dynamic_partition_overwrite && matches!(mode, WriteMode::Truncate);
        let (input, mut mode, column_match, overwrite_predicate) = if !partition.is_empty() {
            let static_values = self
                .resolve_insert_partition(partition, &info, state)
                .await?;
            let (input, column_match) = if !static_values.is_empty() {
                Self::add_static_partition_columns(input, column_match, &info, &static_values)?
            } else {
                (input, column_match)
            };
            let overwrite_predicate = if !static_values.is_empty()
                && matches!(mode, WriteMode::Truncate)
                && !use_session_overwrite_mode
            {
                Self::static_partition_predicate(static_values)
            } else {
                None
            };
            let mode = if matches!(mode, WriteMode::Truncate)
                && overwrite_predicate.is_none()
                && use_session_overwrite_mode
            {
                WriteMode::TruncatePartitions
            } else {
                mode
            };
            (input, mode, column_match, overwrite_predicate)
        } else {
            let mode = if matches!(mode, WriteMode::Truncate) && use_session_overwrite_mode {
                WriteMode::TruncatePartitions
            } else {
                mode
            };
            (input, mode, column_match, None)
        };
        let input = self
            .resolve_replace_on(&mut mode, input, &column_match, &info, state)
            .await?;
        let input = if Self::is_delta_layout_write(&builder.options) {
            Self::align_delta_columns(
                input,
                &metadata.schema,
                &column_match,
                super::delta::DeltaColumnAlignment::Layout,
            )?
        } else {
            input
        };
        let original_input_schema = input.schema().inner().clone();
        let by_name = matches!(column_match, WriteColumnMatch::ByName);
        let merge_schema = mode.is_replace_matching()
            && matches!(column_match, WriteColumnMatch::ByPosition)
            && Self::resolve_boolean_write_option(
                &builder.options,
                &["mergeSchema", "merge_schema"],
            )?
            .unwrap_or(false);
        self.validate_replace_matching(
            &mode,
            &input,
            &column_match,
            &info,
            builder.sql_insert,
            merge_schema,
        )?;
        let input = self.align_replace_matching_columns(
            input,
            &mode,
            &column_match,
            &info,
            builder.sql_insert,
            merge_schema,
        )?;
        let info = if merge_schema {
            self.extend_replace_matching_schema(&info, input.schema(), &column_match, merge_schema)?
        } else {
            info
        };
        let tracked = Self::omitted_identity_columns(&input, &column_match, &info)?;
        let input = if by_name
            && mode.is_replace_matching()
            && input.schema().fields().len() < info.columns.len()
        {
            Box::pin(self.rewrite_write_input_with_column_expressions(
                input,
                column_match,
                &info,
                state,
            ))
            .await?
        } else {
            Box::pin(self.rewrite_write_input(input, column_match, &info, state)).await?
        };
        if by_name
            && let WriteMode::ReplaceUsing {
                columns,
                source_keys,
            } = &mut mode
        {
            self.capture_replace_using_source_keys(
                columns,
                source_keys,
                &original_input_schema,
                input.schema(),
            )?;
        }
        let input = self
            .apply_delta_table_constraints(input, &info, state)
            .await?;
        let mut builder = builder
            .with_identity_columns_to_track(tracked)
            .with_mode(mode)
            .with_target(WriteTarget::DeltaPath {
                path: path.to_string(),
                overwrite_predicate,
            })
            .with_format("delta".to_string());
        if !partition_by.is_empty() {
            builder = builder.with_partition_by(partition_by);
        }
        Box::pin(self.resolve_write_with_builder(input, builder, state)).await
    }
}
