// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, JoinType, ScalarValue};
use datafusion_expr::utils::{expr_to_columns, find_aggregate_exprs, split_conjunction};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, build_join_schema, lit};
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::catalog::CatalogTableColumnIdentity;
use sail_common_datafusion::column_features::{ColumnFeatureKey, ColumnFeatures};
use sail_common_datafusion::datasource::{DataSourceRegistry, MergeInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::RowLevelOperation;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_logical_plan::merge::{
    MergeAssignment, MergeIntoOptions, MergeMatchedAction, MergeMatchedClause,
    MergeNotMatchedBySourceAction, MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction,
    MergeNotMatchedByTargetClause,
};
use sail_logical_plan::row_level::{
    StructFieldAlignment, align_row_level_field_value, evolve_row_level_field,
    row_level_carrier_field,
};
use sail_sql_analyzer::expression::expr_with_default_column_values;

use super::{list_element_field, unwrap_encoded_field};
use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::{PlanResolverState, ident_eq};

// When we receive an unqualified attribute with `plan_id=None`, we need:
// - if it exists only in target -> treat as target
// - if it exists only in source -> treat as source
// - if it exists in both -> default to target
//
// FIXME: We currently disambiguate `plan_id=None` attributes only for MERGE.
// Similar ambiguity can arise in other multi-input operations (e.g. joins) when using
// unqualified column names from ExpressionString / col("..."). Consider a shared resolver utility.
// These are hardcoded values and need to pay attention if other implementations got conflicting values.

const MERGE_TARGET_DEFAULT_PLAN_ID: i64 = i64::MIN + 4242;
const MERGE_SOURCE_DEFAULT_PLAN_ID: i64 = i64::MIN + 4243;

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_merge_into(
        &self,
        merge: spec::MergeInto,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::MergeInto {
            target,
            target_alias,
            source,
            on_condition,
            clauses,
            with_schema_evolution,
        } = merge;

        validate_merge_clause_order(&clauses)?;
        if self.config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
            return Err(PlanError::AnalysisError(
                "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                    .to_string(),
            ));
        }

        let parsed_target_identifier = target
            .parts()
            .iter()
            .map(|part| part.as_ref().to_string())
            .collect::<Vec<_>>();
        let target_metadata = self.resolve_row_level_target(&target, state).await?;
        let target_identifier = if target_metadata.lakehouse_table.is_some() {
            let mut fqn = self
                .ctx
                .extension::<CatalogManager>()?
                .resolve_fully_qualified_object_name(&target_metadata.table_name)?;
            if target_metadata.table_name.len() < parsed_target_identifier.len()
                && let Some(selector) = parsed_target_identifier.last()
            {
                fqn.push(selector.clone());
            }
            fqn
        } else {
            parsed_target_identifier
        };

        let target_alias_string = target_alias
            .as_ref()
            .map(|alias| alias.as_ref().to_string());
        let mut target_plan = self
            .resolve_row_level_table_plan(target.clone(), state)
            .await?;

        if let Some(alias) = target_alias_string.as_ref() {
            target_plan = self.apply_row_level_table_alias(target_plan, alias)?;
        }

        let (source_plan, source_alias_string) = self.resolve_merge_source(source, state).await?;

        let target_schema = target_plan.schema();
        let source_schema = source_plan.schema();

        // Capture the user-facing field names before further resolution pollutes the state.
        let resolved_target_field_names = Self::get_field_names(target_schema, state)?;
        let resolved_source_field_names = Self::get_field_names(source_schema, state)?;

        // Register synthetic plan ids for both sides. These are only used to disambiguate
        // unqualified attributes when the Connect proto omits `plan_id`.
        state.register_plan_schema(target_schema, MERGE_TARGET_DEFAULT_PLAN_ID)?;
        state.register_plan_schema(source_schema, MERGE_SOURCE_DEFAULT_PLAN_ID)?;

        let merge_schema = Arc::new(build_join_schema(
            target_schema,
            source_schema,
            &JoinType::Inner,
        )?);

        let on_condition_source = on_condition.source;
        let on_condition_expr = merge_disambiguate_unqualified_plan_ids(
            on_condition.expr,
            state,
            target_schema,
            source_schema,
            self.config.case_sensitive,
        );
        let on_condition = self
            .resolve_expression(on_condition_expr, &merge_schema, state)
            .await?;
        if Self::expr_contains_default_column_value(&on_condition)? {
            return Err(PlanError::invalid(
                "DEFAULT is not allowed in a MERGE search condition",
            ));
        }
        validate_merge_condition(&on_condition)?;
        let (join_key_pairs, residual_predicates, target_only_predicates) =
            analyze_merge_join(&on_condition, &merge_schema, target_schema.clone());

        let (mut matched_clauses, mut not_matched_by_source, mut not_matched_by_target) = self
            .resolve_merge_clauses(
                clauses,
                target_alias_string.as_deref(),
                &target_identifier,
                &merge_schema,
                target_schema.clone(),
                source_schema.clone(),
                state,
            )
            .await?;
        let identity_columns = self.validate_merge_identity_columns(
            target_schema,
            &resolved_target_field_names,
            &resolved_source_field_names,
            &matched_clauses,
            &not_matched_by_source,
            &not_matched_by_target,
            with_schema_evolution,
        )?;
        let generated_column_exprs = self
            .resolve_delta_merge_generated_column_exprs(
                target_schema,
                source_schema,
                &merge_schema,
                state,
            )
            .await?;
        let default_column_exprs = self
            .resolve_merge_default_column_exprs(target_schema, &resolved_target_field_names, state)
            .await?;
        self.resolve_explicit_merge_defaults(
            &mut matched_clauses,
            &mut not_matched_by_source,
            &mut not_matched_by_target,
            target_schema,
            &resolved_target_field_names,
            &default_column_exprs,
        )?;
        let assignment_schema_ctx = MergeAssignmentSchemaContext {
            target_schema,
            source_schema,
            target_names: &resolved_target_field_names,
            allow_nullable_container_children: target_metadata.format.eq_ignore_ascii_case("delta"),
        };
        self.validate_merge_star_columns(
            &matched_clauses,
            &not_matched_by_target,
            &assignment_schema_ctx,
            &resolved_source_field_names,
            with_schema_evolution,
        )?;
        self.validate_and_align_explicit_merge_assignment_types(
            &mut matched_clauses,
            &mut not_matched_by_source,
            &mut not_matched_by_target,
            &merge_schema,
            &assignment_schema_ctx,
        )?;
        let check_constraint_exprs = self
            .resolve_delta_row_level_check_constraints(
                &target_metadata.format,
                &target_metadata.options,
                target_schema,
                state,
            )
            .await?;

        let target_format = target_metadata.format.clone();
        let options = MergeIntoOptions {
            target_alias: target_alias_string,
            source_alias: source_alias_string,
            target: target_metadata,
            with_schema_evolution,
            case_sensitive: self.config.case_sensitive,
            session_timezone: Arc::clone(&self.config.session_timezone),
            resolved_target_schema: target_schema.clone(),
            resolved_source_schema: source_schema.clone(),
            resolved_target_field_names,
            resolved_source_field_names,
            source_column_aliases: vec![],
            on_condition: ExprWithSource::new(on_condition, on_condition_source),
            matched_clauses,
            not_matched_by_source_clauses: not_matched_by_source,
            not_matched_by_target_clauses: not_matched_by_target,
            join_key_pairs,
            residual_predicates,
            target_only_predicates,
            generated_column_exprs,
            identity_columns,
            default_column_exprs,
            check_constraint_exprs,
        };

        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let lake_source = registry.get_lake_source(&target_format)?;
        let session_state = self.ctx.state();
        Ok(lake_source
            .plan_row_level_operation(
                &session_state,
                RowLevelOperation::Merge(Box::new(MergeInfo {
                    target: Arc::new(target_plan),
                    source: Arc::new(source_plan),
                    options,
                    input_schema: merge_schema,
                })),
            )
            .await?)
    }

    async fn resolve_merge_source(
        &self,
        source: spec::MergeSource,
        state: &mut PlanResolverState,
    ) -> PlanResult<(LogicalPlan, Option<String>)> {
        match source {
            spec::MergeSource::Table { name, alias } => {
                let alias_string = alias.as_ref().map(|a| a.as_ref().to_string());
                let mut plan = self.resolve_row_level_table_plan(name, state).await?;
                if let Some(alias) = alias_string.as_ref() {
                    plan = self.apply_row_level_table_alias(plan, alias)?;
                }
                Ok((plan, alias_string))
            }
            spec::MergeSource::Query { input, alias } => {
                let mut plan = self.resolve_query_plan(*input, state).await?;
                let alias_string = alias.as_ref().map(|a| a.as_ref().to_string());
                if let Some(alias) = alias_string.as_ref() {
                    plan = self.apply_row_level_table_alias(plan, alias)?;
                }
                Ok((plan, alias_string))
            }
        }
    }

    async fn resolve_merge_clauses(
        &self,
        clauses: Vec<spec::MergeClause>,
        target_alias: Option<&str>,
        target_identifier: &[String],
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(
        Vec<MergeMatchedClause>,
        Vec<MergeNotMatchedBySourceClause>,
        Vec<MergeNotMatchedByTargetClause>,
    )> {
        let mut matched = vec![];
        let mut not_matched_by_source = vec![];
        let mut not_matched_by_target = vec![];

        for clause in clauses {
            match clause {
                spec::MergeClause::Matched(inner) => {
                    matched.push(
                        self.resolve_merge_matched_clause(
                            inner,
                            target_alias,
                            target_identifier,
                            merge_schema,
                            target_schema.clone(),
                            source_schema.clone(),
                            state,
                        )
                        .await?,
                    );
                }
                spec::MergeClause::NotMatchedBySource(inner) => {
                    not_matched_by_source.push(
                        self.resolve_merge_not_matched_by_source_clause(
                            inner,
                            target_alias,
                            target_identifier,
                            merge_schema,
                            target_schema.clone(),
                            source_schema.clone(),
                            state,
                        )
                        .await?,
                    );
                }
                spec::MergeClause::NotMatchedByTarget(inner) => {
                    not_matched_by_target.push(
                        self.resolve_merge_not_matched_by_target_clause(
                            inner,
                            target_alias,
                            target_identifier,
                            merge_schema,
                            target_schema.clone(),
                            source_schema.clone(),
                            state,
                        )
                        .await?,
                    );
                }
            }
        }

        Ok((matched, not_matched_by_source, not_matched_by_target))
    }

    async fn resolve_merge_matched_clause(
        &self,
        clause: spec::MergeMatchedClause,
        target_alias: Option<&str>,
        target_identifier: &[String],
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeMatchedClause> {
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                merge_schema,
                &target_schema,
                &source_schema,
                state,
            )
            .await?;
        let action = match clause.action {
            spec::MergeMatchedAction::Delete => MergeMatchedAction::Delete,
            spec::MergeMatchedAction::UpdateAll => MergeMatchedAction::UpdateAll,
            spec::MergeMatchedAction::UpdateSet(assignments) => {
                let assignments = self
                    .resolve_merge_assignments(
                        assignments,
                        target_alias,
                        target_identifier,
                        merge_schema,
                        target_schema,
                        &source_schema,
                        state,
                    )
                    .await?;
                MergeMatchedAction::UpdateSet(assignments)
            }
        };
        Ok(MergeMatchedClause { condition, action })
    }

    async fn resolve_merge_not_matched_by_source_clause(
        &self,
        clause: spec::MergeNotMatchedBySourceClause,
        target_alias: Option<&str>,
        target_identifier: &[String],
        _merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        _source_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeNotMatchedBySourceClause> {
        let empty_source_schema = Arc::new(DFSchema::empty());
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                &target_schema,
                &target_schema,
                &empty_source_schema,
                state,
            )
            .await?;
        let action = match clause.action {
            spec::MergeNotMatchedBySourceAction::Delete => MergeNotMatchedBySourceAction::Delete,
            spec::MergeNotMatchedBySourceAction::UpdateSet(assignments) => {
                let assignments = self
                    .resolve_merge_assignments(
                        assignments,
                        target_alias,
                        target_identifier,
                        &target_schema,
                        target_schema.clone(),
                        &empty_source_schema,
                        state,
                    )
                    .await?;
                MergeNotMatchedBySourceAction::UpdateSet(assignments)
            }
        };
        Ok(MergeNotMatchedBySourceClause { condition, action })
    }

    async fn resolve_merge_not_matched_by_target_clause(
        &self,
        clause: spec::MergeNotMatchedByTargetClause,
        target_alias: Option<&str>,
        target_identifier: &[String],
        _merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeNotMatchedByTargetClause> {
        let empty_target_schema = Arc::new(DFSchema::empty());
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                &source_schema,
                &empty_target_schema,
                &source_schema,
                state,
            )
            .await?;
        let action = match clause.action {
            spec::MergeNotMatchedByTargetAction::InsertAll => {
                MergeNotMatchedByTargetAction::InsertAll
            }
            spec::MergeNotMatchedByTargetAction::InsertColumns { columns, values } => {
                let columns = self
                    .resolve_merge_columns(
                        columns,
                        target_alias,
                        target_identifier,
                        target_schema.clone(),
                        state,
                    )
                    .await?;
                let values = self
                    .resolve_merge_values(
                        values,
                        &source_schema,
                        &empty_target_schema,
                        &source_schema,
                        state,
                    )
                    .await?;
                if columns.len() != values.len() {
                    return Err(PlanError::invalid(
                        "MERGE INSERT column and value counts do not match",
                    ));
                }
                MergeNotMatchedByTargetAction::InsertColumns { columns, values }
            }
        };
        Ok(MergeNotMatchedByTargetClause { condition, action })
    }

    async fn resolve_merge_assignments(
        &self,
        assignments: Vec<(spec::ObjectName, spec::Expr)>,
        target_alias: Option<&str>,
        target_identifier: &[String],
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<MergeAssignment>> {
        let mut out = Vec::with_capacity(assignments.len());
        let mut assigned_columns = HashSet::with_capacity(assignments.len());
        for (column, value) in assignments {
            let resolved_column = self
                .resolve_merge_column(
                    column,
                    target_alias,
                    target_identifier,
                    target_schema.clone(),
                    state,
                )
                .await?;
            let assignment_key = self.merge_name_key(&resolved_column);
            if !assigned_columns.insert(assignment_key) {
                return Err(PlanError::invalid(format!(
                    "Multiple assignments for MERGE target column `{resolved_column}`"
                )));
            }
            let value = merge_disambiguate_unqualified_plan_ids(
                value,
                state,
                &target_schema,
                source_schema,
                self.config.case_sensitive,
            );
            let resolved_value = self
                .resolve_merge_assignment_value(value, merge_schema, state)
                .await?;
            out.push(MergeAssignment {
                column: resolved_column,
                value: resolved_value,
            });
        }
        Ok(out)
    }

    async fn resolve_merge_columns(
        &self,
        columns: Vec<spec::ObjectName>,
        target_alias: Option<&str>,
        target_identifier: &[String],
        target_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<String>> {
        let mut out = Vec::with_capacity(columns.len());
        let mut assigned_columns = HashSet::with_capacity(columns.len());
        for column in columns {
            let resolved_column = self
                .resolve_merge_column(
                    column,
                    target_alias,
                    target_identifier,
                    target_schema.clone(),
                    state,
                )
                .await?;
            let assignment_key = self.merge_name_key(&resolved_column);
            if !assigned_columns.insert(assignment_key) {
                return Err(PlanError::invalid(format!(
                    "Multiple assignments for MERGE target column `{resolved_column}`"
                )));
            }
            out.push(resolved_column);
        }
        Ok(out)
    }

    async fn resolve_merge_values(
        &self,
        values: Vec<spec::Expr>,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Expr>> {
        let mut out = Vec::with_capacity(values.len());
        for value in values {
            let value = merge_disambiguate_unqualified_plan_ids(
                value,
                state,
                target_schema,
                source_schema,
                self.config.case_sensitive,
            );
            out.push(
                self.resolve_merge_assignment_value(value, merge_schema, state)
                    .await?,
            );
        }
        Ok(out)
    }

    async fn resolve_merge_assignment_value(
        &self,
        value: spec::Expr,
        schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        // Ordinary resolution (including lambda scope) takes precedence over DEFAULT.
        // Schema disambiguation has already bound real columns to their plan IDs.
        match self.resolve_expression(value.clone(), schema, state).await {
            Ok(value) => Ok(value),
            Err(error) => {
                let fallback = expr_with_default_column_values(value);
                let Ok(fallback) = self.resolve_expression(fallback, schema, state).await else {
                    // Preserve errors for ambiguous, qualified, or plan-bound references.
                    return Err(error);
                };
                if Self::is_default_column_value_expr(&fallback) {
                    Ok(fallback)
                } else if Self::expr_contains_default_column_value(&fallback)? {
                    Err(PlanError::invalid(
                        "DEFAULT must be a standalone MERGE assignment value",
                    ))
                } else {
                    Err(error)
                }
            }
        }
    }

    async fn resolve_merge_column(
        &self,
        column: spec::ObjectName,
        target_alias: Option<&str>,
        target_identifier: &[String],
        target_schema: datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<String> {
        let column = if target_alias.is_none()
            && let [qualifier @ .., col_name] = column.parts()
            && !qualifier.is_empty()
            && qualifier.len() <= target_identifier.len()
            && qualifier
                .iter()
                .rev()
                .zip(target_identifier.iter().rev())
                .all(|(left, right)| ident_eq(left.as_ref(), right, self.config.case_sensitive))
        {
            spec::ObjectName::bare(col_name.clone())
        } else {
            column
        };
        let expr = spec::Expr::UnresolvedAttribute {
            name: column,
            plan_id: None,
            is_metadata_column: false,
        };
        let resolved = self.resolve_expression(expr, &target_schema, state).await?;
        match resolved {
            Expr::Column(column) => Ok(column.name),
            _ => Err(PlanError::invalid(
                "MERGE assignments must reference columns only",
            )),
        }
    }

    async fn resolve_merge_optional_condition(
        &self,
        expression: Option<spec::ExprWithSource>,
        schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<ExprWithSource>> {
        match expression {
            Some(expr) => {
                let condition = self
                    .resolve_expression(
                        merge_disambiguate_unqualified_plan_ids(
                            expr.expr,
                            state,
                            target_schema,
                            source_schema,
                            self.config.case_sensitive,
                        ),
                        schema,
                        state,
                    )
                    .await?;
                if Self::expr_contains_default_column_value(&condition)? {
                    return Err(PlanError::invalid(
                        "DEFAULT is not allowed in a MERGE clause condition",
                    ));
                }
                validate_merge_condition(&condition)?;
                Ok(Some(ExprWithSource::new(condition, expr.source)))
            }
            None => Ok(None),
        }
    }

    pub(in crate::resolver) fn merge_name_key(&self, name: &str) -> String {
        if self.config.case_sensitive {
            name.to_string()
        } else {
            sail_common::utils::string::spark_case_insensitive_name_key(name)
        }
    }

    fn merge_names_equal(&self, left: &str, right: &str) -> bool {
        ident_eq(left, right, self.config.case_sensitive)
    }

    fn validate_merge_identity_columns(
        &self,
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        source_names: &[String],
        matched: &[MergeMatchedClause],
        target_only: &[MergeNotMatchedBySourceClause],
        inserts: &[MergeNotMatchedByTargetClause],
        with_schema_evolution: bool,
    ) -> PlanResult<Vec<(String, CatalogTableColumnIdentity)>> {
        let mut identities = Vec::new();
        for (field, name) in target_schema.fields().iter().zip(target_names) {
            let features = ColumnFeatures::from_field(field);
            let has_identity = [
                ColumnFeatureKey::IdentityStart,
                ColumnFeatureKey::IdentityStep,
                ColumnFeatureKey::IdentityAllowExplicitInsert,
                ColumnFeatureKey::IdentityHighWaterMark,
            ]
            .into_iter()
            .any(|key| features.raw(key).is_some());
            if !has_identity {
                continue;
            }
            let identity = features.identity().ok_or_else(|| {
                PlanError::invalid(format!("Invalid identity metadata for `{name}`"))
            })?;
            if field.data_type() != &DataType::Int64 || identity.step == 0 {
                return Err(PlanError::invalid(format!(
                    "Identity column `{name}` requires BIGINT and a nonzero step"
                )));
            }
            if features
                .raw(ColumnFeatureKey::IdentityHighWaterMark)
                .is_some()
                && identity.high_water_mark.is_none()
            {
                return Err(PlanError::invalid(format!(
                    "Invalid identity watermark for `{name}`"
                )));
            }
            if let Some(hwm) = identity.high_water_mark {
                let offset = i128::from(hwm) - i128::from(identity.start);
                if offset % i128::from(identity.step) != 0 || offset / i128::from(identity.step) < 0
                {
                    return Err(PlanError::invalid(format!(
                        "Invalid identity watermark for `{name}`"
                    )));
                }
            }
            let source_supplies_identity = source_names
                .iter()
                .any(|source| self.merge_names_equal(source, name));
            let assigns_identity = |assignments: &[MergeAssignment]| {
                assignments
                    .iter()
                    .any(|assignment| assignment.column == *field.name())
            };
            if matched.iter().any(|clause| match &clause.action {
                MergeMatchedAction::UpdateAll => !with_schema_evolution || source_supplies_identity,
                MergeMatchedAction::UpdateSet(assignments) => assigns_identity(assignments),
                MergeMatchedAction::Delete => false,
            }) || target_only.iter().any(|clause| match &clause.action {
                MergeNotMatchedBySourceAction::UpdateSet(assignments) => {
                    assigns_identity(assignments)
                }
                MergeNotMatchedBySourceAction::Delete => false,
            }) {
                return Err(PlanError::invalid(format!(
                    "MERGE UPDATE cannot assign Delta identity column `{name}`"
                )));
            }
            for clause in inserts {
                let supplied = match &clause.action {
                    MergeNotMatchedByTargetAction::InsertAll => {
                        if !source_supplies_identity && !with_schema_evolution {
                            return Err(PlanError::unsupported(
                                "MERGE INSERT * omitting identity columns is not supported; use named columns or schema evolution",
                            ));
                        }
                        source_supplies_identity
                    }
                    MergeNotMatchedByTargetAction::InsertColumns { columns, values } => {
                        if let Some(index) =
                            columns.iter().position(|column| column == field.name())
                            && let Some(val) = values.get(index)
                        {
                            if Self::expr_contains_default_column_value(val)? {
                                return Err(PlanError::unsupported(
                                    "MERGE DEFAULT for an identity column is not supported; omit the column",
                                ));
                            }
                            true
                        } else {
                            false
                        }
                    }
                };
                if supplied && !identity.allow_explicit_insert {
                    return Err(PlanError::invalid(format!(
                        "Providing values for GENERATED ALWAYS AS IDENTITY column `{name}` is not supported"
                    )));
                }
            }
            identities.push((field.name().clone(), identity));
        }
        Ok(identities)
    }

    fn validate_merge_star_columns(
        &self,
        matched_clauses: &[MergeMatchedClause],
        not_matched_by_target_clauses: &[MergeNotMatchedByTargetClause],
        ctx: &MergeAssignmentSchemaContext<'_>,
        source_names: &[String],
        with_schema_evolution: bool,
    ) -> PlanResult<()> {
        let has_star_action = matched_clauses
            .iter()
            .any(|clause| matches!(clause.action, MergeMatchedAction::UpdateAll))
            || not_matched_by_target_clauses
                .iter()
                .any(|clause| matches!(clause.action, MergeNotMatchedByTargetAction::InsertAll));
        if !has_star_action {
            return Ok(());
        }

        for (target_field, target_name) in ctx.target_schema.fields().iter().zip(ctx.target_names) {
            let source_index = source_names
                .iter()
                .position(|source_name| self.merge_names_equal(source_name, target_name));
            let Some(source_index) = source_index else {
                if with_schema_evolution
                    || ColumnFeatures::from_field(target_field)
                        .generation_expression()
                        .is_some()
                {
                    continue;
                }
                return Err(PlanError::invalid(format!(
                    "Cannot resolve source column `{target_name}` for MERGE * action without schema evolution"
                )));
            };
            let source_field = ctx
                .source_schema
                .fields()
                .get(source_index)
                .ok_or_else(|| {
                    PlanError::invalid(format!(
                        "MERGE source schema is missing field `{target_name}`"
                    ))
                })?;
            let evolved_target = with_schema_evolution.then(|| {
                evolve_row_level_field(target_field, source_field, self.config.case_sensitive)
            });
            let target_field_for_check = evolved_target.as_ref().unwrap_or(target_field.as_ref());
            self.validate_store_assignment_field(
                source_field.as_ref(),
                target_field_for_check,
                target_name,
                ctx.allow_nullable_container_children,
            )?;
        }
        Ok(())
    }

    async fn resolve_merge_default_column_exprs(
        &self,
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, Expr)>> {
        let empty_schema = Arc::new(DFSchema::empty());
        let mut defaults = Vec::new();
        for (field, target_name) in target_schema.fields().iter().zip(target_names) {
            if let Some(default) = ColumnFeatures::from_field(field).current_default_value()? {
                defaults.push((target_name.clone(), lit(default)));
                continue;
            }
            let Some(default) = ColumnFeatures::from_field(field).current_default() else {
                continue;
            };
            let resolved = self
                .resolve_column_default_expression(&default, &empty_schema, state)
                .await?;
            defaults.push((target_name.clone(), resolved));
        }
        Ok(defaults)
    }

    fn resolve_explicit_merge_defaults(
        &self,
        matched_clauses: &mut [MergeMatchedClause],
        not_matched_by_source_clauses: &mut [MergeNotMatchedBySourceClause],
        not_matched_by_target_clauses: &mut [MergeNotMatchedByTargetClause],
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        default_column_exprs: &[(String, Expr)],
    ) -> PlanResult<()> {
        for clause in matched_clauses {
            if let MergeMatchedAction::UpdateSet(assignments) = &mut clause.action {
                self.resolve_merge_assignment_defaults(
                    assignments,
                    target_schema,
                    target_names,
                    default_column_exprs,
                )?;
            }
        }
        for clause in not_matched_by_source_clauses {
            if let MergeNotMatchedBySourceAction::UpdateSet(assignments) = &mut clause.action {
                self.resolve_merge_assignment_defaults(
                    assignments,
                    target_schema,
                    target_names,
                    default_column_exprs,
                )?;
            }
        }
        for clause in not_matched_by_target_clauses {
            if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } =
                &mut clause.action
            {
                for (column, value) in columns.iter().zip(values.iter_mut()) {
                    let target_index = Self::merge_target_field_index(target_schema, column)?;
                    if let Some(default) = self.resolve_merge_default_value(
                        value,
                        target_index,
                        target_schema,
                        target_names,
                        default_column_exprs,
                    )? {
                        *value = default;
                    }
                }
            }
        }
        Ok(())
    }

    fn resolve_merge_assignment_defaults(
        &self,
        assignments: &mut [MergeAssignment],
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        default_column_exprs: &[(String, Expr)],
    ) -> PlanResult<()> {
        for assignment in assignments {
            let target_index = Self::merge_target_field_index(target_schema, &assignment.column)?;
            if let Some(default) = self.resolve_merge_default_value(
                &assignment.value,
                target_index,
                target_schema,
                target_names,
                default_column_exprs,
            )? {
                assignment.value = default;
            }
        }
        Ok(())
    }

    fn resolve_merge_default_value(
        &self,
        value: &Expr,
        target_index: usize,
        target_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        default_column_exprs: &[(String, Expr)],
    ) -> PlanResult<Option<Expr>> {
        if !Self::expr_contains_default_column_value(value)? {
            return Ok(None);
        }
        if !Self::is_default_column_value_expr(value) {
            return Err(PlanError::invalid(
                "DEFAULT must be a standalone MERGE assignment value",
            ));
        }
        let target_name = target_names.get(target_index).ok_or_else(|| {
            PlanError::invalid("MERGE target field name is missing during DEFAULT resolution")
        })?;
        if let Some((_, default)) = default_column_exprs
            .iter()
            .find(|(column, _)| self.merge_names_equal(column, target_name))
        {
            return Ok(Some(default.clone()));
        }
        let target_field = target_schema.fields().get(target_index).ok_or_else(|| {
            PlanError::invalid("MERGE target field is missing during DEFAULT resolution")
        })?;
        if !target_field.is_nullable()
            || ColumnFeatures::from_field(target_field).is_not_null_constraint()
        {
            return Err(PlanError::AnalysisError(format!(
                "[NO_DEFAULT_COLUMN_VALUE_AVAILABLE] Can't determine the default value for `{target_name}` since it is not nullable and it has no default value."
            )));
        }
        Ok(Some(lit(ScalarValue::try_new_null(
            row_level_carrier_field(target_field.as_ref()).data_type(),
        )?)))
    }

    fn validate_and_align_explicit_merge_assignment_types(
        &self,
        matched_clauses: &mut [MergeMatchedClause],
        not_matched_by_source_clauses: &mut [MergeNotMatchedBySourceClause],
        not_matched_by_target_clauses: &mut [MergeNotMatchedByTargetClause],
        merge_schema: &datafusion_common::DFSchemaRef,
        ctx: &MergeAssignmentSchemaContext<'_>,
    ) -> PlanResult<()> {
        for clause in matched_clauses {
            if let MergeMatchedAction::UpdateSet(assignments) = &mut clause.action {
                self.validate_and_align_merge_assignments(assignments, merge_schema, ctx)?;
            }
        }
        for clause in not_matched_by_source_clauses {
            if let MergeNotMatchedBySourceAction::UpdateSet(assignments) = &mut clause.action {
                self.validate_and_align_merge_assignments(assignments, ctx.target_schema, ctx)?;
            }
        }
        for clause in not_matched_by_target_clauses {
            if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } =
                &mut clause.action
            {
                for (column, value) in columns.iter().zip(values.iter_mut()) {
                    let target_index = Self::merge_target_field_index(ctx.target_schema, column)?;
                    self.validate_and_align_merge_value(
                        value,
                        ctx.source_schema,
                        target_index,
                        ctx,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn validate_and_align_merge_assignments(
        &self,
        assignments: &mut [MergeAssignment],
        value_schema: &datafusion_common::DFSchemaRef,
        ctx: &MergeAssignmentSchemaContext<'_>,
    ) -> PlanResult<()> {
        for assignment in assignments {
            let target_index =
                Self::merge_target_field_index(ctx.target_schema, &assignment.column)?;
            self.validate_and_align_merge_value(
                &mut assignment.value,
                value_schema,
                target_index,
                ctx,
            )?;
        }
        Ok(())
    }

    fn validate_and_align_merge_value(
        &self,
        value: &mut Expr,
        value_schema: &datafusion_common::DFSchemaRef,
        target_index: usize,
        ctx: &MergeAssignmentSchemaContext<'_>,
    ) -> PlanResult<()> {
        let (_, write_field) = value.to_field(value_schema)?;
        let target_field = ctx
            .target_schema
            .fields()
            .get(target_index)
            .ok_or_else(|| {
                PlanError::invalid("MERGE target field is missing during assignment validation")
            })?;
        let target_name = ctx.target_names.get(target_index).ok_or_else(|| {
            PlanError::invalid("MERGE target field name is missing during assignment validation")
        })?;
        self.validate_store_assignment_field(
            write_field.as_ref(),
            target_field.as_ref(),
            target_name,
            ctx.allow_nullable_container_children,
        )?;
        *value = align_row_level_field_value(
            value.clone(),
            Some(write_field.as_ref()),
            target_field.as_ref(),
            self.config.case_sensitive,
            StructFieldAlignment::Exact,
            &self.config.session_timezone_label(),
        )?;
        Ok(())
    }

    pub(super) fn validate_store_assignment_field(
        &self,
        write_field: &Field,
        target_field: &Field,
        target_name: &str,
        allow_nullable_container_children: bool,
    ) -> PlanResult<()> {
        if store_assignment_compatible_field(
            write_field,
            target_field,
            self.config.store_assignment_policy,
            self.config.case_sensitive,
            allow_nullable_container_children,
        ) {
            Ok(())
        } else {
            Err(PlanError::AnalysisError(format!(
                "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{target_name}` \"{}\" to \"{}\".",
                write_field.data_type(),
                target_field.data_type()
            )))
        }
    }

    fn merge_target_field_index(
        target_schema: &datafusion_common::DFSchemaRef,
        column: &str,
    ) -> PlanResult<usize> {
        target_schema
            .index_of_column_by_name(None, column)
            .ok_or_else(|| {
                PlanError::invalid(format!("Cannot resolve MERGE target column `{column}`"))
            })
    }
}

fn validate_merge_clause_order(clauses: &[spec::MergeClause]) -> PlanResult<()> {
    let mut matched_unconditional = false;
    let mut not_matched_by_source_unconditional = false;
    let mut not_matched_by_target_unconditional = false;

    for clause in clauses {
        match clause {
            spec::MergeClause::Matched(clause) => {
                if matched_unconditional {
                    return Err(PlanError::invalid(
                        "[NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION] When there are more than one MATCHED clauses in a MERGE statement, only the last MATCHED clause can omit the condition.",
                    ));
                }
                matched_unconditional = clause.condition.is_none();
            }
            spec::MergeClause::NotMatchedBySource(clause) => {
                if not_matched_by_source_unconditional {
                    return Err(PlanError::invalid(
                        "[NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION] When there are more than one NOT MATCHED BY SOURCE clauses in a MERGE statement, only the last NOT MATCHED BY SOURCE clause can omit the condition.",
                    ));
                }
                not_matched_by_source_unconditional = clause.condition.is_none();
            }
            spec::MergeClause::NotMatchedByTarget(clause) => {
                if not_matched_by_target_unconditional {
                    return Err(PlanError::invalid(
                        "[NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION] When there are more than one NOT MATCHED [BY TARGET] clauses in a MERGE statement, only the last NOT MATCHED [BY TARGET] clause can omit the condition.",
                    ));
                }
                not_matched_by_target_unconditional = clause.condition.is_none();
            }
        }
    }
    Ok(())
}

struct MergeAssignmentSchemaContext<'a> {
    target_schema: &'a datafusion_common::DFSchemaRef,
    source_schema: &'a datafusion_common::DFSchemaRef,
    target_names: &'a [String],
    allow_nullable_container_children: bool,
}

fn store_assignment_compatible_field(
    write_field: &Field,
    target_field: &Field,
    policy: StoreAssignmentPolicy,
    case_sensitive: bool,
    allow_nullable_container_children: bool,
) -> bool {
    let write_type = write_field.data_type();
    let target_type = target_field.data_type();

    if matches!(write_type, DataType::Null) {
        return true;
    }

    if let Some(unwrapped) = unwrap_encoded_field(write_field) {
        return store_assignment_compatible_field(
            &unwrapped,
            target_field,
            policy,
            case_sensitive,
            allow_nullable_container_children,
        );
    }
    if let Some(unwrapped) = unwrap_encoded_field(target_field) {
        return store_assignment_compatible_field(
            write_field,
            &unwrapped,
            policy,
            case_sensitive,
            allow_nullable_container_children,
        );
    }

    match (
        is_variant_storage_field(write_field),
        is_variant_storage_field(target_field),
    ) {
        (true, true) => return true,
        (true, false) | (false, true) => return false,
        (false, false) => {}
    }

    if let (Some(write_elem), Some(target_elem)) = (
        list_element_field(write_type),
        list_element_field(target_type),
    ) {
        return (allow_nullable_container_children
            || resolvable_nullability(write_elem.is_nullable(), target_elem.is_nullable()))
            && store_assignment_compatible_field(
                write_elem,
                target_elem,
                policy,
                case_sensitive,
                allow_nullable_container_children,
            );
    }

    if let (Some((write_key, write_value)), Some((target_key, target_value))) =
        (map_fields(write_type), map_fields(target_type))
    {
        return (allow_nullable_container_children
            || resolvable_nullability(write_value.is_nullable(), target_value.is_nullable()))
            && store_assignment_compatible_field(
                write_key,
                target_key,
                policy,
                case_sensitive,
                allow_nullable_container_children,
            )
            && store_assignment_compatible_field(
                write_value,
                target_value,
                policy,
                case_sensitive,
                allow_nullable_container_children,
            );
    }

    if let (DataType::Struct(write_fields), DataType::Struct(target_fields)) =
        (write_type, target_type)
    {
        return write_fields.len() == target_fields.len()
            && target_fields.iter().all(|target_child| {
                let mut matching_fields = write_fields.iter().filter(|write_child| {
                    ident_eq(write_child.name(), target_child.name(), case_sensitive)
                });
                let Some(write_child) = matching_fields.next() else {
                    return false;
                };
                matching_fields.next().is_none()
                    && (allow_nullable_container_children
                        || resolvable_nullability(
                            write_child.is_nullable(),
                            target_child.is_nullable(),
                        ))
                    && store_assignment_compatible_field(
                        write_child.as_ref(),
                        target_child.as_ref(),
                        policy,
                        case_sensitive,
                        allow_nullable_container_children,
                    )
            });
    }

    if is_nested_type(write_type) || is_nested_type(target_type) {
        return false;
    }

    match policy {
        StoreAssignmentPolicy::Ansi => ansi_store_assignment_compatible(write_type, target_type),
        StoreAssignmentPolicy::Strict => {
            strict_store_assignment_compatible(write_type, target_type)
        }
        StoreAssignmentPolicy::Legacy => false,
    }
}

fn map_fields(data_type: &DataType) -> Option<(&Field, &Field)> {
    let DataType::Map(entries, _) = data_type else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    let [key, value] = fields.as_ref() else {
        return None;
    };
    Some((key.as_ref(), value.as_ref()))
}

fn is_nested_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::ListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::LargeList(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
            | DataType::RunEndEncoded(_, _)
    )
}

fn resolvable_nullability(write_nullable: bool, target_nullable: bool) -> bool {
    !write_nullable || target_nullable
}

fn ansi_store_assignment_compatible(write_type: &DataType, target_type: &DataType) -> bool {
    write_type == target_type
        || matches!(write_type, DataType::Null)
        || (is_numeric_type(write_type) && is_numeric_type(target_type))
        || (is_atomic_type(write_type) && is_string_type(target_type))
        || (is_interval_type(write_type) && is_string_type(target_type))
        || (is_datetime_type(write_type) && is_datetime_type(target_type))
}

fn strict_store_assignment_compatible(write_type: &DataType, target_type: &DataType) -> bool {
    write_type == target_type
        || matches!(write_type, DataType::Null)
        || decimal_wider_than(target_type, write_type)
        || decimal_tighter_than(write_type, target_type)
        || legal_numeric_precedence(write_type, target_type)
        || (is_date_type(write_type) && is_timestamp_type(target_type))
        || (is_timestamp_type(write_type) && is_timestamp_type(target_type))
        || (is_atomic_type(write_type) && is_string_type(target_type))
        || (is_interval_type(write_type) && is_string_type(target_type))
        || (is_timestamp_ltz_type(write_type) && matches!(target_type, DataType::Int64))
        || (matches!(write_type, DataType::Int64) && is_timestamp_ltz_type(target_type))
        || interval_family_matches(write_type, target_type)
}

fn is_numeric_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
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
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_datetime_type(data_type: &DataType) -> bool {
    is_date_type(data_type) || is_timestamp_type(data_type)
}

fn is_date_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

fn is_timestamp_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, _))
}

fn is_timestamp_ltz_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_))
    )
}

fn is_interval_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(_))
}

fn is_atomic_type(data_type: &DataType) -> bool {
    !matches!(data_type, DataType::Null) && !is_nested_type(data_type)
}

fn decimal_parts(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}

fn integral_decimal_precision(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 | DataType::UInt64 => Some(20),
        _ => None,
    }
}

fn decimal_wider_than(target_type: &DataType, write_type: &DataType) -> bool {
    let Some((target_precision, target_scale)) = decimal_parts(target_type) else {
        return false;
    };
    let write_decimal = decimal_parts(write_type)
        .or_else(|| integral_decimal_precision(write_type).map(|precision| (precision, 0)));
    let Some((write_precision, write_scale)) = write_decimal else {
        return false;
    };
    i16::from(target_precision) - i16::from(target_scale)
        >= i16::from(write_precision) - i16::from(write_scale)
        && target_scale >= write_scale
}

fn decimal_tighter_than(write_type: &DataType, target_type: &DataType) -> bool {
    let Some((write_precision, write_scale)) = decimal_parts(write_type) else {
        return false;
    };
    if let Some((target_precision, target_scale)) = decimal_parts(target_type) {
        return i16::from(write_precision) - i16::from(write_scale)
            <= i16::from(target_precision) - i16::from(target_scale)
            && write_scale <= target_scale;
    }
    integral_decimal_precision(target_type)
        .is_some_and(|target_precision| write_precision < target_precision && write_scale == 0)
}

fn legal_numeric_precedence(write_type: &DataType, target_type: &DataType) -> bool {
    let rank = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(0),
        DataType::Int16 => Some(1),
        DataType::Int32 => Some(2),
        DataType::Int64 => Some(3),
        DataType::Float16 | DataType::Float32 => Some(4),
        DataType::Float64 => Some(5),
        _ => None,
    };
    if let (Some(write_rank), Some(target_rank)) = (rank(write_type), rank(target_type)) {
        return write_rank < target_rank;
    }

    let unsigned_bits = |data_type: &DataType| match data_type {
        DataType::UInt8 => Some(8),
        DataType::UInt16 => Some(16),
        DataType::UInt32 => Some(32),
        DataType::UInt64 => Some(64),
        _ => None,
    };
    let signed_bits = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    };
    match (unsigned_bits(write_type), unsigned_bits(target_type)) {
        (Some(write_bits), Some(target_bits)) => return write_bits < target_bits,
        (Some(write_bits), None) => {
            if let Some(target_bits) = signed_bits(target_type) {
                return write_bits < target_bits;
            }
            return matches!(
                target_type,
                DataType::Float16 | DataType::Float32 | DataType::Float64
            );
        }
        _ => {}
    }
    false
}

fn interval_family_matches(write_type: &DataType, target_type: &DataType) -> bool {
    matches!(
        (write_type, target_type),
        (
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::YearMonth)
        ) | (
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano),
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano)
        )
    )
}

fn validate_merge_condition(condition: &Expr) -> PlanResult<()> {
    if condition.is_volatile() {
        return Err(PlanError::AnalysisError(
            "Non-deterministic expressions are not allowed in MERGE conditions".to_string(),
        ));
    }

    let mut contains_subquery = false;
    condition.apply(|expr| {
        if matches!(
            expr,
            Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::ScalarSubquery(_)
        ) {
            contains_subquery = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    })?;
    if contains_subquery {
        return Err(PlanError::AnalysisError(
            "Subqueries are not allowed in MERGE conditions".to_string(),
        ));
    }

    if !find_aggregate_exprs([condition]).is_empty() {
        return Err(PlanError::AnalysisError(
            "Aggregate expressions are not allowed in MERGE conditions".to_string(),
        ));
    }

    Ok(())
}

fn merge_schema_has_column_name(
    schema: &datafusion_common::DFSchemaRef,
    state: &PlanResolverState,
    name: &str,
    case_sensitive: bool,
) -> bool {
    schema.iter().any(|(_qualifier, field)| {
        state
            .get_field_info(field.name())
            .is_ok_and(|info| !info.is_hidden() && ident_eq(info.name(), name, case_sensitive))
    })
}

/// Disambiguate unqualified MERGE references against the target and source schemas.
pub(super) fn merge_disambiguate_unqualified_plan_ids(
    expr: spec::Expr,
    state: &PlanResolverState,
    target_schema: &datafusion_common::DFSchemaRef,
    source_schema: &datafusion_common::DFSchemaRef,
    case_sensitive: bool,
) -> spec::Expr {
    use spec::Expr;

    match expr {
        Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column,
        } => {
            // Only disambiguate a bare identifier like `id`. Qualified identifiers
            // like `t.id` should be resolved using the qualifier.
            if let [part] = name.parts() {
                let col = part.as_ref();
                let in_target =
                    merge_schema_has_column_name(target_schema, state, col, case_sensitive);
                let in_source =
                    merge_schema_has_column_name(source_schema, state, col, case_sensitive);
                let plan_id = match (in_target, in_source) {
                    (true, false) => Some(MERGE_TARGET_DEFAULT_PLAN_ID),
                    (false, true) => Some(MERGE_SOURCE_DEFAULT_PLAN_ID),
                    (true, true) => Some(MERGE_TARGET_DEFAULT_PLAN_ID),
                    (false, false) => None,
                };
                Expr::UnresolvedAttribute {
                    name,
                    plan_id,
                    is_metadata_column,
                }
            } else {
                Expr::UnresolvedAttribute {
                    name,
                    plan_id: None,
                    is_metadata_column,
                }
            }
        }
        Expr::UnresolvedAttribute { .. } => expr,
        Expr::Literal(_) => expr,
        Expr::UnresolvedTime { .. } => expr,
        Expr::UnresolvedFunction(mut f) => {
            f.arguments = f
                .arguments
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect();
            Expr::UnresolvedFunction(f)
        }
        Expr::UnresolvedStar {
            target,
            plan_id: None,
            wildcard_options,
        } => Expr::UnresolvedStar {
            target,
            plan_id: Some(MERGE_TARGET_DEFAULT_PLAN_ID),
            wildcard_options,
        },
        Expr::UnresolvedStar { .. } => expr,
        Expr::Alias {
            expr,
            name,
            metadata,
        } => Expr::Alias {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            name,
            metadata,
        },
        Expr::Cast {
            expr,
            cast_to_type,
            naming,
            is_try,
        } => Expr::Cast {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            cast_to_type,
            naming,
            is_try,
        },
        Expr::UnresolvedRegex {
            col_name,
            plan_id: None,
        } => Expr::UnresolvedRegex {
            col_name,
            plan_id: Some(MERGE_TARGET_DEFAULT_PLAN_ID),
        },
        Expr::UnresolvedRegex { .. } => expr,
        Expr::SortOrder(sort) => Expr::SortOrder(spec::SortOrder {
            child: Box::new(merge_disambiguate_unqualified_plan_ids(
                *sort.child,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            ..sort
        }),
        Expr::LambdaFunction {
            function,
            arguments,
        } => Expr::LambdaFunction {
            function: Box::new(merge_disambiguate_unqualified_plan_ids(
                *function,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            arguments,
        },
        Expr::Window {
            window_function,
            window,
        } => Expr::Window {
            window_function: Box::new(merge_disambiguate_unqualified_plan_ids(
                *window_function,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            window,
        },
        Expr::UnresolvedExtractValue { child, extraction } => Expr::UnresolvedExtractValue {
            child: Box::new(merge_disambiguate_unqualified_plan_ids(
                *child,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            extraction: Box::new(merge_disambiguate_unqualified_plan_ids(
                *extraction,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::UpdateFields {
            struct_expression,
            field_name,
            value_expression,
        } => Expr::UpdateFields {
            struct_expression: Box::new(merge_disambiguate_unqualified_plan_ids(
                *struct_expression,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            field_name,
            value_expression: value_expression.map(|v| {
                Box::new(merge_disambiguate_unqualified_plan_ids(
                    *v,
                    state,
                    target_schema,
                    source_schema,
                    case_sensitive,
                ))
            }),
        },
        Expr::UnresolvedNamedLambdaVariable(_) => expr,
        Expr::CommonInlineUserDefinedFunction(_) => expr,
        Expr::CallFunction {
            function_name,
            arguments,
        } => Expr::CallFunction {
            function_name,
            arguments: arguments
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
        },
        Expr::DefaultColumnValue | Expr::Placeholder(_) => expr,
        Expr::Rollup(exprs) => Expr::Rollup(
            exprs
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
        ),
        Expr::Cube(exprs) => Expr::Cube(
            exprs
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
        ),
        Expr::GroupingSets(sets) => Expr::GroupingSets(
            sets.into_iter()
                .map(|set| {
                    set.into_iter()
                        .map(|e| {
                            merge_disambiguate_unqualified_plan_ids(
                                e,
                                state,
                                target_schema,
                                source_schema,
                                case_sensitive,
                            )
                        })
                        .collect()
                })
                .collect(),
        ),
        Expr::InSubquery {
            expr,
            subquery,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            subquery,
            negated,
        },
        Expr::ScalarSubquery { .. } => expr,
        Expr::Exists { .. } => expr,
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            list: list
                .into_iter()
                .map(|e| {
                    merge_disambiguate_unqualified_plan_ids(
                        e,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
            negated,
        },
        Expr::IsFalse(e) => Expr::IsFalse(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNotFalse(e) => Expr::IsNotFalse(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsTrue(e) => Expr::IsTrue(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNotTrue(e) => Expr::IsNotTrue(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNull(e) => Expr::IsNull(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNotNull(e) => Expr::IsNotNull(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsUnknown(e) => Expr::IsUnknown(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
        ))),
        Expr::IsNotUnknown(e) => {
            Expr::IsNotUnknown(Box::new(merge_disambiguate_unqualified_plan_ids(
                *e,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )))
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => Expr::Between {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            negated,
            low: Box::new(merge_disambiguate_unqualified_plan_ids(
                *low,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            high: Box::new(merge_disambiguate_unqualified_plan_ids(
                *high,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::IsDistinctFrom { left, right } => Expr::IsDistinctFrom {
            left: Box::new(merge_disambiguate_unqualified_plan_ids(
                *left,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            right: Box::new(merge_disambiguate_unqualified_plan_ids(
                *right,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::IsNotDistinctFrom { left, right } => Expr::IsNotDistinctFrom {
            left: Box::new(merge_disambiguate_unqualified_plan_ids(
                *left,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            right: Box::new(merge_disambiguate_unqualified_plan_ids(
                *right,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::SimilarTo {
            expr,
            pattern,
            negated,
            escape_char,
            case_insensitive,
        } => Expr::SimilarTo {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            pattern: Box::new(merge_disambiguate_unqualified_plan_ids(
                *pattern,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
            negated,
            escape_char,
            case_insensitive,
        },
        Expr::Table { expr } => Expr::Table {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *expr,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::UnresolvedDate { .. } => expr,
        Expr::UnresolvedTimestamp { .. } => expr,
        Expr::IdentifierClause { expr: inner } => Expr::IdentifierClause {
            expr: Box::new(merge_disambiguate_unqualified_plan_ids(
                *inner,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
        Expr::Subquery {
            plan_id,
            subquery_type,
            in_subquery_values,
            negated,
        } => Expr::Subquery {
            plan_id,
            subquery_type,
            in_subquery_values: in_subquery_values
                .into_iter()
                .map(|value_expr| {
                    merge_disambiguate_unqualified_plan_ids(
                        value_expr,
                        state,
                        target_schema,
                        source_schema,
                        case_sensitive,
                    )
                })
                .collect(),
            negated,
        },
        // NamedArgument is not expected in MERGE statements; pass through unchanged
        Expr::NamedArgument { key, value } => Expr::NamedArgument {
            key,
            value: Box::new(merge_disambiguate_unqualified_plan_ids(
                *value,
                state,
                target_schema,
                source_schema,
                case_sensitive,
            )),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExprColumnDomain {
    None,
    TargetOnly,
    SourceOnly,
    Mixed,
}

fn classify_expr_domain(
    expr: &Expr,
    merge_schema: &datafusion_common::DFSchemaRef,
    target_len: usize,
) -> ExprColumnDomain {
    use std::collections::HashSet;

    let mut seen_target = false;
    let mut seen_source = false;
    let mut cols: HashSet<datafusion_common::Column> = HashSet::new();
    if expr_to_columns(expr, &mut cols).is_err() {
        return ExprColumnDomain::Mixed;
    }
    for col in cols.into_iter() {
        match merge_schema.index_of_column(&col) {
            Ok(idx) => {
                if idx < target_len {
                    seen_target = true;
                } else {
                    seen_source = true;
                }
            }
            _ => {
                return ExprColumnDomain::Mixed;
            }
        }
    }
    match (seen_target, seen_source) {
        (false, false) => ExprColumnDomain::None,
        (true, false) => ExprColumnDomain::TargetOnly,
        (false, true) => ExprColumnDomain::SourceOnly,
        (true, true) => ExprColumnDomain::Mixed,
    }
}

/// Extract join key pairs and residual predicates from the ON condition.
/// target_len is the number of target columns in the merged schema.
fn analyze_merge_join(
    on_condition: &Expr,
    merge_schema: &datafusion_common::DFSchemaRef,
    target_schema: datafusion_common::DFSchemaRef,
) -> (Vec<(Expr, Expr)>, Vec<Expr>, Vec<Expr>) {
    let mut join_key_pairs = Vec::new();
    let mut residual_predicates = Vec::new();
    let mut target_only_predicates = Vec::new();

    let target_len = target_schema.fields().len();

    for predicate in split_conjunction(on_condition) {
        if let Expr::BinaryExpr(be) = predicate
            && be.op == datafusion_expr::Operator::Eq
        {
            let left_domain = classify_expr_domain(&be.left, merge_schema, target_len);
            let right_domain = classify_expr_domain(&be.right, merge_schema, target_len);
            match (left_domain, right_domain) {
                (ExprColumnDomain::TargetOnly, ExprColumnDomain::SourceOnly) => {
                    join_key_pairs.push(((*be.left).clone(), (*be.right).clone()));
                    continue;
                }
                (ExprColumnDomain::SourceOnly, ExprColumnDomain::TargetOnly) => {
                    join_key_pairs.push(((*be.right).clone(), (*be.left).clone()));
                    continue;
                }
                _ => {}
            }
        }

        if classify_expr_domain(predicate, merge_schema, target_len) == ExprColumnDomain::TargetOnly
        {
            target_only_predicates.push(predicate.clone());
        }
        residual_predicates.push(predicate.clone());
    }

    (join_key_pairs, residual_predicates, target_only_predicates)
}
