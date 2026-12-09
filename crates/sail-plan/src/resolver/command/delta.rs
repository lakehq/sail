// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::{Column, DFSchema, DFSchemaRef};
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::{
    EmptyRelation, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, ScalarUDF, col,
    lit,
};
use sail_catalog::command::CatalogCommand;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::AlterTableOptions;
use sail_common::spec::{self, SPARK_METADATA_JSON_KEY};
use sail_common::utils::string::{delta_col_eq, delta_col_key};
use sail_common_datafusion::catalog::{LakehouseOperation, TableColumnStatus, TableKind};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, SinkInfo, SourceInfo, find_path_in_options,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::rename::schema::rename_schema;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_logical_plan::barrier::BarrierNode;
use sail_logical_plan::check_constraints::{
    DeltaCheckConstraintExpr, DeltaConstraintViolation, apply_delta_check_constraint_filter,
};

use super::merge::merge_disambiguate_unqualified_plan_ids;
use super::row_level::is_missing_lake_path_datafusion_error;
use super::write::{TableInfo, WriteColumnMatch, WriteMode};
use super::{list_element_field, unwrap_encoded_field};
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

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
                    .find(|column| delta_col_eq(&column.name, field.name()))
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
                        .any(|(generated, _)| delta_col_eq(generated.name(), field.name()))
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
            if !same_generated_column_field(field.as_ref(), actual.as_ref()) {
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

    pub(super) async fn rewrite_data_source_delta_table_features(
        &self,
        input: LogicalPlan,
        format: &str,
        mode: &WriteMode,
        info: &mut SinkInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<(LogicalPlan, Option<Schema>, bool)> {
        if !is_delta_format(format) {
            return Ok((input, None, false));
        }
        let overwrite_schema = Self::resolve_boolean_write_option(
            &info.options,
            &["overwriteSchema", "overwrite_schema"],
        )?
        .unwrap_or(false);
        let merge_schema =
            Self::resolve_boolean_write_option(&info.options, &["mergeSchema", "merge_schema"])?
                .unwrap_or(false);
        let effective_overwrite_schema =
            overwrite_schema && !matches!(mode, WriteMode::TruncateIf { .. });
        if merge_schema && effective_overwrite_schema {
            return Err(PlanError::invalid(
                "Cannot specify both mergeSchema and overwriteSchema options",
            ));
        }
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
            return Ok((input, None, false));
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
                return Ok((input, None, false));
            }
        };

        if info.lakehouse_table.is_none()
            && metadata_has_catalog_managed_feature(&metadata.properties)
        {
            return Ok((input, None, true));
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
            let input = self
                .apply_retained_delta_check_constraints(input, &metadata.properties, state)
                .await?;
            let evolved_schema = input.schema().inner().as_ref().clone();
            return Ok((input, Some(evolved_schema), true));
        }

        let mut default_values = HashMap::new();
        for field in metadata.schema.fields() {
            if let Some(value) = ColumnFeatures::from_field(field).current_default_value()? {
                default_values.insert(field.name().clone(), value);
            }
        }
        let columns = metadata
            .schema
            .fields()
            .iter()
            .map(|field| {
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
                    comment: features.comment(),
                    default: features.current_default(),
                    generated_always_as: features.generation_expression(),
                    identity: features.identity(),
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                }
            })
            .collect::<Vec<_>>();
        let partition_by = metadata.partition_by.unwrap_or_default();
        let table_info = TableInfo {
            catalog_table: None,
            default_values,
            lakehouse_table: info.lakehouse_table.clone(),
            has_committed_storage_metadata: true,
            columns,
            location: Some(path),
            format: format.to_string(),
            partition_by,
            sort_by: vec![],
            bucket_by: None,
            properties: metadata.properties.clone(),
            write_options: vec![],
        };

        if !info.partition_by.is_empty()
            && !table_info.is_empty_or_equivalent_partitioning(&info.partition_by, false)
        {
            return Ok((input, None, true));
        }

        if matches!(mode, WriteMode::TruncateIf { .. }) && !merge_schema {
            for field in input.schema().fields() {
                if !table_info
                    .columns
                    .iter()
                    .any(|column| delta_col_eq(&column.name, field.name()))
                {
                    return Err(PlanError::invalid(format!(
                        "column not found in target table: {}",
                        field.name()
                    )));
                }
            }
        }

        let cond_schema = Self::build_delta_replace_where_schema(
            &table_info,
            input.schema().inner().as_ref(),
            merge_schema,
        );
        info.identity_columns_to_track
            .extend(self.omitted_identity_columns(
                &input,
                &WriteColumnMatch::ByName,
                &table_info,
                info.sql_insert,
                merge_schema,
            )?);
        let input = self
            .rewrite_data_source_delta_write_input(
                input,
                &table_info,
                info.sql_insert,
                &info.options,
                merge_schema,
                state,
            )
            .await?;
        let mut constraints = delta_constraints_from_schema_and_properties(
            metadata.schema.fields().iter().map(|field| field.as_ref()),
            &metadata.properties,
        )?;
        if merge_schema {
            append_new_field_delta_invariants(
                metadata.schema.fields().iter().map(|field| field.as_ref()),
                input
                    .schema()
                    .inner()
                    .fields()
                    .iter()
                    .map(|field| field.as_ref()),
                &[],
                &mut constraints,
            )?;
        }
        let input = self
            .apply_delta_check_constraints(input, constraints, state)
            .await?;
        Ok((input, Some(cond_schema), true))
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
            Ok(props) => props,
            Err(err) if is_missing_lake_path_datafusion_error(&err) => properties.clone(),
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
        let resolved_expr = self.resolve_expression(expr, &schema, state).await?;
        let data_type = resolved_expr.get_type(&schema)?;
        if data_type != DataType::Boolean {
            return Err(PlanError::invalid(format!(
                "Delta CHECK constraint `{name}` expression `{expression_source}` must evaluate to BOOLEAN, got {data_type}"
            )));
        }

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

        let command = self.resolve_catalog_command(CatalogCommand::AlterTable {
            table: table.into(),
            if_exists,
            options: AlterTableOptions::AddCheckConstraint {
                name,
                expression: expression_source,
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
        include_input_field_invariants: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !is_delta_format(format) {
            return Ok(input);
        }
        let mut constraints = Vec::new();
        if include_input_field_invariants {
            for field in input.schema().inner().fields() {
                collect_field_delta_invariants_only(field.as_ref(), &[], &mut constraints)?;
            }
        }
        constraints.extend(delta_check_constraints_from_option_layers(&info.options));
        self.apply_delta_check_constraints(input, constraints, state)
            .await
    }

    pub(super) async fn apply_retained_delta_check_constraints(
        &self,
        input: LogicalPlan,
        properties: &[(String, String)],
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut constraints = Vec::new();
        for field in input.schema().inner().fields() {
            collect_field_delta_invariants_only(field.as_ref(), &[], &mut constraints)?;
        }
        constraints.extend(delta_check_constraints_from_properties(properties));
        self.apply_delta_check_constraints(input, constraints, state)
            .await
    }

    pub(super) fn build_delta_replace_where_schema(
        info: &TableInfo,
        input_schema: &Schema,
        merge_schema: bool,
    ) -> Schema {
        let mut fields = info
            .columns
            .iter()
            .map(|col| Arc::new(col.field()))
            .collect::<Vec<_>>();
        if merge_schema {
            for field in input_schema.fields() {
                if let Some(existing_slot) = fields
                    .iter_mut()
                    .find(|existing| delta_col_eq(existing.name(), field.name()))
                {
                    *existing_slot = Arc::new(merge_replace_where_field(
                        existing_slot.as_ref(),
                        field.as_ref(),
                    ));
                } else {
                    fields.push(Arc::new(nullable_query_field(field.as_ref())));
                }
            }
        }
        Schema::new(fields)
    }

    pub(super) async fn apply_delta_table_constraints(
        &self,
        input: LogicalPlan,
        info: &TableInfo,
        merge_schema: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !is_delta_format(&info.format) {
            return Ok(input);
        }
        let (existing_fields, mut constraints) =
            self.delta_constraints_from_table_info(info, state).await?;
        if merge_schema {
            append_new_field_delta_invariants(
                existing_fields.iter(),
                input
                    .schema()
                    .inner()
                    .fields()
                    .iter()
                    .map(|field| field.as_ref()),
                &[],
                &mut constraints,
            )?;
        }
        self.apply_delta_check_constraints(input, constraints, state)
            .await
    }

    pub(super) async fn resolve_delta_row_level_check_constraints(
        &self,
        format: &str,
        options: &[OptionLayer],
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
        self.resolve_delta_check_constraints(constraints, target_schema, state)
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
            );
            let resolved = self
                .resolve_expression(disambiguated, merge_schema, state)
                .await?;
            out.push((actual_name, resolved));
        }
        Ok(out)
    }

    async fn apply_delta_check_constraints(
        &self,
        input: LogicalPlan,
        constraints: Vec<DeltaCheckConstraint>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if constraints.is_empty() {
            return Ok(input);
        }
        let original_schema = input.schema().clone();
        let field_ids = original_schema
            .fields()
            .iter()
            .map(|field| state.register_field_name(field.name().clone()))
            .collect::<Vec<_>>();
        let intermediate_exprs = input
            .schema()
            .columns()
            .into_iter()
            .zip(field_ids.iter())
            .map(|(column, field_id)| col(column).alias(field_id.clone()))
            .collect::<Vec<_>>();
        let intermediate = LogicalPlanBuilder::new(input)
            .project(intermediate_exprs)?
            .build()?;
        let constraints = self
            .resolve_delta_check_constraints(constraints, intermediate.schema(), state)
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
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<DeltaCheckConstraintExpr>> {
        let mut out = Vec::with_capacity(constraints.len());
        for constraint in constraints {
            let spec_expr =
                parse_delta_check_constraint_expr(&constraint.name, &constraint.expression)?;
            let expr = self.resolve_expression(spec_expr, schema, state).await?;
            let data_type = expr.get_type(schema)?;
            if data_type != DataType::Boolean {
                return Err(PlanError::invalid(format!(
                    "Delta CHECK constraint `{}` expression `{}` must evaluate to BOOLEAN, got {data_type}",
                    constraint.name, constraint.expression
                )));
            }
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
    ) -> PlanResult<(Vec<Field>, Vec<DeltaCheckConstraint>)> {
        if let Some(metadata) = self.infer_existing_delta_metadata(info, state).await? {
            let existing_fields = metadata
                .schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>();
            let constraints = delta_constraints_from_schema_and_properties(
                existing_fields.iter(),
                &metadata.properties,
            )?;
            return Ok((existing_fields, constraints));
        }
        let schema = info
            .columns
            .iter()
            .map(|column| column.field())
            .collect::<Vec<_>>();
        let constraints =
            delta_constraints_from_schema_and_properties(schema.iter(), &info.properties)?;
        Ok((schema, constraints))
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

fn normalize_comparable_delta_primitive(data_type: &DataType) -> DataType {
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
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        DataType::Timestamp(_, None) => {
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)
        }
        other => other.clone(),
    }
}

pub(super) fn same_generated_column_field(expected: &Field, actual: &Field) -> bool {
    if let Some(unwrapped) = unwrap_encoded_field(expected) {
        return same_generated_column_field(&unwrapped, actual);
    }
    if let Some(unwrapped) = unwrap_encoded_field(actual) {
        return same_generated_column_field(expected, &unwrapped);
    }
    match (
        is_variant_storage_field(expected),
        is_variant_storage_field(actual),
    ) {
        (true, true) => return true,
        (true, false) | (false, true) => return false,
        (false, false) => {}
    }
    if let (Some(left), Some(right)) = (
        list_element_field(expected.data_type()),
        list_element_field(actual.data_type()),
    ) {
        return same_generated_column_field(left, right);
    }
    match (expected.data_type(), actual.data_type()) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    delta_col_eq(left.name(), right.name())
                        && same_generated_column_field(left.as_ref(), right.as_ref())
                })
        }
        (DataType::Map(left, _), DataType::Map(right, _)) => {
            let (DataType::Struct(left_entries), DataType::Struct(right_entries)) =
                (left.data_type(), right.data_type())
            else {
                return false;
            };
            let ([lk, lv], [rk, rv]) = (left_entries.as_ref(), right_entries.as_ref()) else {
                return false;
            };
            same_generated_column_field(lk.as_ref(), rk.as_ref())
                && same_generated_column_field(lv.as_ref(), rv.as_ref())
        }
        (
            DataType::Timestamp(left_unit, left_zone),
            DataType::Timestamp(right_unit, right_zone),
        ) if left_zone.is_some() || right_zone.is_some() => {
            left_unit == right_unit && left_zone.is_some() == right_zone.is_some()
        }
        (left, right) => {
            normalize_comparable_delta_primitive(left)
                == normalize_comparable_delta_primitive(right)
        }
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
    constraints.sort_by_key(|a| delta_col_key(&a.name));
    constraints
}

fn delta_check_constraints_from_properties(
    properties: &[(String, String)],
) -> Vec<DeltaCheckConstraint> {
    let mut constraints = Vec::new();
    upsert_delta_check_constraints(&mut constraints, properties);
    constraints.sort_by_key(|a| delta_col_key(&a.name));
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
    if is_variant_storage_field(field) {
        return Ok(());
    }
    if let Some(unwrapped) = unwrap_encoded_field(field) {
        if let DataType::Struct(children) = unwrapped.data_type() {
            for child in children {
                collect_field_delta_constraints(child.as_ref(), &path, out)?;
            }
        }
        return Ok(());
    }
    if let DataType::Struct(children) = field.data_type() {
        for child in children {
            collect_field_delta_constraints(child.as_ref(), &path, out)?;
        }
    }
    Ok(())
}

fn collect_field_delta_invariants_only(
    field: &Field,
    ancestors: &[&str],
    out: &mut Vec<DeltaCheckConstraint>,
) -> PlanResult<()> {
    let mut path = Vec::with_capacity(ancestors.len() + 1);
    path.extend_from_slice(ancestors);
    path.push(field.name().as_str());
    let display_path = path.join(".");

    if let Some(inv_sql) = delta_invariant_expression(field, &display_path)? {
        out.push(DeltaCheckConstraint {
            name: format!("{display_path} invariant"),
            expression: inv_sql,
            violation: DeltaConstraintViolation::Invariant {
                column: display_path,
            },
        });
    }
    if is_variant_storage_field(field) {
        return Ok(());
    }
    if let Some(unwrapped) = unwrap_encoded_field(field) {
        if let DataType::Struct(children) = unwrapped.data_type() {
            for child in children {
                collect_field_delta_invariants_only(child.as_ref(), &path, out)?;
            }
        }
        return Ok(());
    }
    if let DataType::Struct(children) = field.data_type() {
        for child in children {
            collect_field_delta_invariants_only(child.as_ref(), &path, out)?;
        }
    }
    Ok(())
}

fn append_new_field_delta_invariants<'a>(
    existing_fields: impl IntoIterator<Item = &'a Field>,
    input_fields: impl IntoIterator<Item = &'a Field>,
    ancestors: &[&str],
    out: &mut Vec<DeltaCheckConstraint>,
) -> PlanResult<()> {
    let existing: Vec<&Field> = existing_fields.into_iter().collect();
    let input: Vec<&Field> = input_fields.into_iter().collect();
    append_new_field_delta_invariants_slices(&existing, &input, ancestors, out)
}

fn append_new_field_delta_invariants_slices(
    existing: &[&Field],
    input: &[&Field],
    ancestors: &[&str],
    out: &mut Vec<DeltaCheckConstraint>,
) -> PlanResult<()> {
    for &input_field in input {
        let Some(&existing_field) = existing
            .iter()
            .find(|candidate| delta_col_eq(candidate.name(), input_field.name()))
        else {
            collect_field_delta_invariants_only(input_field, ancestors, out)?;
            continue;
        };
        if is_variant_storage_field(existing_field) || is_variant_storage_field(input_field) {
            continue;
        }
        let existing_unwrapped = unwrap_encoded_field(existing_field);
        let existing_ref = existing_unwrapped.as_ref().unwrap_or(existing_field);
        let input_unwrapped = unwrap_encoded_field(input_field);
        let input_ref = input_unwrapped.as_ref().unwrap_or(input_field);
        if matches!(existing_ref.data_type(), DataType::Null)
            && !matches!(input_ref.data_type(), DataType::Null)
        {
            if let DataType::Struct(input_children) = input_ref.data_type() {
                let mut path = Vec::with_capacity(ancestors.len() + 1);
                path.extend_from_slice(ancestors);
                path.push(existing_field.name().as_str());
                for child in input_children {
                    collect_field_delta_invariants_only(child.as_ref(), &path, out)?;
                }
            }
            continue;
        }
        if let (DataType::Struct(existing_children), DataType::Struct(input_children)) =
            (existing_ref.data_type(), input_ref.data_type())
        {
            let mut path = Vec::with_capacity(ancestors.len() + 1);
            path.extend_from_slice(ancestors);
            path.push(existing_field.name().as_str());
            let existing_child_refs: Vec<&Field> =
                existing_children.iter().map(|f| f.as_ref()).collect();
            let input_child_refs: Vec<&Field> = input_children.iter().map(|f| f.as_ref()).collect();
            append_new_field_delta_invariants_slices(
                &existing_child_refs,
                &input_child_refs,
                &path,
                out,
            )?;
        }
    }
    Ok(())
}

fn merge_replace_where_field(existing: &Field, incoming: &Field) -> Field {
    if is_variant_storage_field(existing) || is_variant_storage_field(incoming) {
        return existing.clone();
    }
    let incoming_unwrapped = unwrap_encoded_field(incoming);
    let incoming_ref = incoming_unwrapped.as_ref().unwrap_or(incoming);
    if matches!(existing.data_type(), DataType::Null)
        && !matches!(incoming_ref.data_type(), DataType::Null)
    {
        return nullable_query_field(incoming_ref).with_name(existing.name());
    }
    if let (DataType::Struct(existing_children), DataType::Struct(incoming_children)) =
        (existing.data_type(), incoming_ref.data_type())
    {
        let mut merged_children = existing_children.iter().cloned().collect::<Vec<_>>();
        for incoming_child in incoming_children {
            if let Some(existing_slot) = merged_children
                .iter_mut()
                .find(|candidate| delta_col_eq(candidate.name(), incoming_child.name()))
            {
                *existing_slot = Arc::new(merge_replace_where_field(
                    existing_slot.as_ref(),
                    incoming_child.as_ref(),
                ));
            } else {
                merged_children.push(Arc::new(nullable_query_field(incoming_child.as_ref())));
            }
        }
        return existing
            .clone()
            .with_data_type(DataType::Struct(merged_children.into()));
    }
    existing.clone()
}

fn metadata_has_catalog_managed_feature(properties: &[(String, String)]) -> bool {
    properties.iter().any(|(key, value)| {
        (key.eq_ignore_ascii_case("delta.feature.catalogManaged")
            || key.eq_ignore_ascii_case("delta.feature.catalogOwned")
            || key.eq_ignore_ascii_case("delta.feature.catalogOwned-preview"))
            && value.trim().eq_ignore_ascii_case("supported")
    })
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
    delta_col_eq(left, right)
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
