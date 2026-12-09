// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, ScalarUDF, lit};
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{DataSourceRegistry, UpdateAssignment, UpdateInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::RowLevelOperation;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_logical_plan::row_level::{
    StructFieldAlignment, align_row_level_field_value, row_level_carrier_field,
};

use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::{PlanResolverState, ident_eq};

enum UpdateAssignmentValue {
    Expression(spec::Expr),
    Struct(Vec<(String, UpdateAssignmentValue)>),
}

fn rebuild_update_struct(
    original: spec::Expr,
    data_type: &DataType,
    assignments: &[(Vec<String>, spec::Expr)],
) -> PlanResult<UpdateAssignmentValue> {
    if assignments.is_empty() {
        return Ok(UpdateAssignmentValue::Expression(original));
    }
    if let Some((_, value)) = assignments.iter().find(|(path, _)| path.is_empty()) {
        return Ok(UpdateAssignmentValue::Expression(value.clone()));
    }
    let DataType::Struct(fields) = data_type else {
        return Err(PlanError::invalid(
            "nested UPDATE assignment requires a struct",
        ));
    };
    let children = fields
        .iter()
        .map(|field| {
            let child = spec::Expr::UnresolvedExtractValue {
                child: Box::new(original.clone()),
                extraction: Box::new(spec::Expr::Literal(spec::Literal::Utf8 {
                    value: Some(field.name().clone()),
                })),
            };
            let child_assignments = assignments
                .iter()
                .filter_map(|(path, value)| {
                    let (first, rest) = path.split_first()?;
                    (first == field.name()).then(|| (rest.to_vec(), value.clone()))
                })
                .collect::<Vec<_>>();
            Ok((
                field.name().clone(),
                rebuild_update_struct(child, field.data_type(), &child_assignments)?,
            ))
        })
        .collect::<PlanResult<Vec<_>>>()?;
    Ok(UpdateAssignmentValue::Struct(children))
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_update(
        &self,
        table: spec::ObjectName,
        table_alias: Option<spec::Identifier>,
        assignments: Vec<(spec::ObjectName, spec::Expr)>,
        condition: Option<spec::ExprWithSource>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if self.config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
            return Err(PlanError::AnalysisError(
                "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                    .to_string(),
            ));
        }
        let parsed_target_identifier = table
            .parts()
            .iter()
            .map(|part| part.as_ref().to_string())
            .collect::<Vec<_>>();
        let target = self.resolve_row_level_target(&table, state).await?;
        let target_identifier = if target.lakehouse_table.is_some() {
            let mut fqn = self
                .ctx
                .extension::<CatalogManager>()?
                .resolve_fully_qualified_object_name(&target.table_name)?;
            if target.table_name.len() < parsed_target_identifier.len()
                && let Some(selector) = parsed_target_identifier.last()
            {
                fqn.push(selector.clone());
            }
            fqn
        } else {
            parsed_target_identifier
        };
        let target_format = target.format.clone();
        let mut target_plan = self.resolve_row_level_table_plan(table, state).await?;
        let target_alias = table_alias.as_ref().map(|alias| alias.as_ref().to_string());
        if let Some(alias) = table_alias {
            target_plan = self.apply_row_level_table_alias(target_plan, alias.as_ref())?;
        }

        let input_schema = target_plan.schema().clone();
        let resolved_target_field_names = Self::get_field_names(&input_schema, state)?;
        let assignments = self.normalize_update_assignment_targets(
            assignments,
            target_alias.as_deref(),
            &target_identifier,
            &input_schema,
            &resolved_target_field_names,
        )?;

        let mut seen_columns = HashSet::new();
        let mut resolved_assignments = Vec::with_capacity(assignments.len());
        for (column, value) in assignments {
            let column_expr = spec::Expr::UnresolvedAttribute {
                name: column,
                plan_id: None,
                is_metadata_column: false,
            };
            let column = match self
                .resolve_expression(column_expr, &input_schema, state)
                .await?
            {
                Expr::Column(column) => state
                    .get_field_info(&column.name)
                    .map(|info| info.name().to_string())
                    .unwrap_or(column.name),
                _ => {
                    return Err(PlanError::invalid(
                        "UPDATE assignments must reference columns only",
                    ));
                }
            };
            let column_key = if self.config.case_sensitive {
                column.clone()
            } else {
                column.to_lowercase()
            };
            if !seen_columns.insert(column_key) {
                return Err(PlanError::invalid(format!(
                    "UPDATE assigns column '{column}' more than once"
                )));
            }
            let mut value = self
                .resolve_update_assignment_value(value, &input_schema, state)
                .await?;
            let target_index = resolved_target_field_names
                .iter()
                .position(|name| ident_eq(name, &column, self.config.case_sensitive))
                .ok_or_else(|| {
                    PlanError::invalid(format!("Cannot resolve UPDATE target column `{column}`"))
                })?;
            let target_field = input_schema.fields().get(target_index).ok_or_else(|| {
                PlanError::invalid("UPDATE target field is missing during assignment validation")
            })?;
            if target_format.eq_ignore_ascii_case("delta")
                && ColumnFeatures::from_field(target_field)
                    .identity()
                    .is_some()
            {
                return Err(PlanError::unsupported(format!(
                    "UPDATE cannot assign Delta identity column '{column}'"
                )));
            }
            if Self::expr_contains_default_column_value(&value)? {
                if !Self::is_standalone_default_column_value_expr(&value) {
                    return Err(PlanError::invalid(
                        "DEFAULT must be a standalone UPDATE assignment value",
                    ));
                }
                value = if let Some(default) =
                    ColumnFeatures::from_field(target_field).current_default_value()?
                {
                    lit(default)
                } else if let Some(default) =
                    ColumnFeatures::from_field(target_field).current_default()
                {
                    self.resolve_column_default_expression(
                        &default,
                        &Arc::new(DFSchema::empty()),
                        state,
                    )
                    .await?
                } else if !target_field.is_nullable()
                    || ColumnFeatures::from_field(target_field).is_not_null_constraint()
                {
                    return Err(PlanError::AnalysisError(format!(
                        "[NO_DEFAULT_COLUMN_VALUE_AVAILABLE] Can't determine the default value for `{column}` since it is not nullable and it has no default value."
                    )));
                } else {
                    lit(ScalarValue::try_new_null(
                        row_level_carrier_field(target_field.as_ref()).data_type(),
                    )?)
                };
            }
            let (_, write_field) = value.to_field(&input_schema)?;
            self.validate_store_assignment_field(
                write_field.as_ref(),
                target_field.as_ref(),
                &column,
            )?;
            value = align_row_level_field_value(
                value,
                Some(write_field.as_ref()),
                target_field.as_ref(),
                self.config.case_sensitive,
                StructFieldAlignment::Exact,
                &self.config.session_timezone_label(),
            )?;
            resolved_assignments.push(UpdateAssignment { column, value });
        }

        let condition = match condition {
            Some(condition) => {
                let expression = self
                    .resolve_expression(condition.expr, &input_schema, state)
                    .await?;
                if Self::expr_contains_default_column_value(&expression)? {
                    return Err(PlanError::invalid(
                        "DEFAULT is not allowed in an UPDATE condition",
                    ));
                }
                self.validate_row_level_condition("UPDATE", &expression)?;
                Some(ExprWithSource::new(expression, condition.source))
            }
            None => None,
        };
        let generated_column_exprs = self
            .resolve_delta_update_generated_column_exprs(&input_schema, state)
            .await?;
        let check_constraint_exprs = self
            .resolve_delta_row_level_check_constraints(
                &target.format,
                &target.options,
                &input_schema,
                state,
            )
            .await?;

        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        registry
            .get_lake_source(&target_format)?
            .plan_row_level_operation(
                &self.ctx.state(),
                RowLevelOperation::Update(Box::new(UpdateInfo {
                    target_plan: Arc::new(target_plan),
                    target,
                    condition,
                    assignments: resolved_assignments,
                    input_schema,
                    resolved_target_field_names,
                    case_sensitive: self.config.case_sensitive,
                    generated_column_exprs,
                    check_constraint_exprs,
                })),
            )
            .await
            .map_err(PlanError::from)
    }

    #[async_recursion::async_recursion]
    async fn resolve_update_assignment_value(
        &self,
        value: UpdateAssignmentValue,
        input_schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        match value {
            UpdateAssignmentValue::Expression(expr) => {
                self.resolve_expression(expr, input_schema, state).await
            }
            UpdateAssignmentValue::Struct(children) => {
                let mut names = Vec::with_capacity(children.len());
                let mut expressions = Vec::with_capacity(children.len());
                for (name, value) in children {
                    names.push(name);
                    expressions.push(
                        self.resolve_update_assignment_value(value, input_schema, state)
                            .await?,
                    );
                }
                Ok(ScalarUDF::from(StructFromFields::new(names)).call(expressions))
            }
        }
    }

    fn normalize_update_assignment_targets(
        &self,
        assignments: Vec<(spec::ObjectName, spec::Expr)>,
        target_alias: Option<&str>,
        target_identifier: &[String],
        input_schema: &DFSchemaRef,
        resolved_target_field_names: &[String],
    ) -> PlanResult<Vec<(spec::ObjectName, UpdateAssignmentValue)>> {
        let names_equal =
            |left: &str, right: &str| ident_eq(left, right, self.config.case_sensitive);
        let mut paths = Vec::<Vec<String>>::new();
        let mut grouped = Vec::<(String, DataType, Vec<(Vec<String>, spec::Expr)>)>::new();

        for (column, value) in assignments {
            let mut parts = column
                .parts()
                .iter()
                .map(|part| part.as_ref().to_string())
                .collect::<Vec<_>>();
            let has_alias_qualifier = parts.len() > 1
                && parts.first().is_some_and(|first| {
                    target_alias.is_some_and(|alias| names_equal(alias, first))
                });
            if has_alias_qualifier {
                parts.remove(0);
            } else if target_alias.is_none()
                && let Some(root_position) = (1..parts.len()).rev().find(|&pos| {
                    let qualifier = parts.get(..pos).unwrap_or_default();
                    let root_matches = parts.get(pos).is_some_and(|part| {
                        resolved_target_field_names
                            .iter()
                            .any(|name| names_equal(name, part))
                    });
                    root_matches
                        && qualifier.len() <= target_identifier.len()
                        && qualifier
                            .iter()
                            .rev()
                            .zip(target_identifier.iter().rev())
                            .all(|(left, right)| names_equal(left, right))
                })
            {
                parts.drain(..root_position);
            }
            let Some(root_index) = parts.first().and_then(|root| {
                resolved_target_field_names
                    .iter()
                    .position(|name| names_equal(name, root))
            }) else {
                return Err(PlanError::invalid(format!(
                    "Cannot resolve UPDATE target column `{}`",
                    parts.join(".")
                )));
            };
            let root_name = resolved_target_field_names
                .get(root_index)
                .cloned()
                .ok_or_else(|| {
                    PlanError::invalid("UPDATE target column name is missing during resolution")
                })?;
            let root_field = input_schema.fields().get(root_index).ok_or_else(|| {
                PlanError::invalid("UPDATE target field is missing during resolution")
            })?;
            let mut canonical_path = vec![root_name.clone()];
            let mut current_field: &FieldRef = root_field;
            for requested in parts.get(1..).unwrap_or_default() {
                if is_variant_storage_field(current_field.as_ref()) {
                    return Err(PlanError::invalid(format!(
                        "Cannot update nested field `{}` because `{}` is not a struct",
                        parts.join("."),
                        canonical_path.join(".")
                    )));
                }
                let DataType::Struct(fields) = current_field.data_type() else {
                    return Err(PlanError::invalid(format!(
                        "Cannot update nested field `{}` because `{}` is not a struct",
                        parts.join("."),
                        canonical_path.join(".")
                    )));
                };
                let Some(field) = fields
                    .iter()
                    .find(|field| names_equal(field.name(), requested))
                else {
                    return Err(PlanError::invalid(format!(
                        "Cannot resolve UPDATE target field `{}`",
                        parts.join(".")
                    )));
                };
                canonical_path.push(field.name().clone());
                current_field = field;
            }
            if paths.iter().any(|existing| existing == &canonical_path) {
                return Err(PlanError::invalid(format!(
                    "UPDATE assigns column '{}' more than once",
                    canonical_path.join(".")
                )));
            }
            if paths.iter().any(|existing| {
                canonical_path.starts_with(existing) || existing.starts_with(&canonical_path)
            }) {
                return Err(PlanError::invalid(format!(
                    "UPDATE assigns overlapping target path '{}' more than once",
                    canonical_path.join(".")
                )));
            }
            paths.push(canonical_path.clone());
            let sub_path = canonical_path.get(1..).unwrap_or_default().to_vec();

            if let Some((_, _, assignments)) =
                grouped.iter_mut().find(|(root, _, _)| root == &root_name)
            {
                assignments.push((sub_path, value));
            } else {
                grouped.push((
                    root_name,
                    root_field.data_type().clone(),
                    vec![(sub_path, value)],
                ));
            }
        }

        grouped
            .into_iter()
            .map(|(column, data_type, assignments)| {
                let original = spec::Expr::UnresolvedAttribute {
                    name: spec::ObjectName::bare(column.clone()),
                    plan_id: None,
                    is_metadata_column: false,
                };
                Ok((
                    spec::ObjectName::bare(column),
                    rebuild_update_struct(original, &data_type, &assignments)?,
                ))
            })
            .collect()
    }
}
