// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion_common::arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, JoinType, ScalarValue};
use datafusion_expr::utils::{expr_to_columns, find_aggregate_exprs, split_conjunction};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, ScalarUDF, build_join_schema, lit};
use datafusion_functions::core::get_field;
use datafusion_functions::core::getfield::GetFieldFunc;
use sail_common::spec;
use sail_common_datafusion::catalog::CatalogTableColumnIdentity;
use sail_common_datafusion::column_features::{ColumnFeatureKey, ColumnFeatures};
use sail_common_datafusion::data_type::unwrap_encoded_field;
use sail_common_datafusion::datasource::{DataSourceRegistry, MergeInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::RowLevelOperation;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::metadata::{
    TYPE_METADATA_KEYS, field_time_precision, fields_have_same_logical_type,
};
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_logical_plan::merge::{
    MergeAssignment, MergeIntoOptions, MergeMatchedAction, MergeMatchedClause,
    MergeNotMatchedBySourceAction, MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction,
    MergeNotMatchedByTargetClause,
};
use sail_logical_plan::row_level::{
    StructFieldAlignment, align_row_level_value, evolve_row_level_field, evolved_new_field,
};
use sail_sql_analyzer::expression::expr_with_default_column_values;

use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::attribute::qualifier_matches;
use crate::resolver::state::PlanResolverState;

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
const MERGE_ORIGINAL_JOIN_PLAN_ID: i64 = i64::MIN + 4244;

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
            mut clauses,
            with_schema_evolution,
        } = merge;

        validate_merge_clause_order(&clauses)?;
        if self.config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
            return Err(PlanError::AnalysisError(
                "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                    .to_string(),
            ));
        }

        let target_metadata = self.resolve_row_level_target(&target, state).await?;
        let is_iceberg = target_metadata.format.eq_ignore_ascii_case("iceberg");
        let with_schema_evolution = with_schema_evolution
            && (!is_iceberg
                || Self::table_property_bool(
                    &target_metadata.options,
                    "write.spark.auto-schema-evolution.enabled",
                )
                .unwrap_or(true));
        let iceberg_evolution = with_schema_evolution && is_iceberg;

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

        if iceberg_evolution {
            // Keep a common ID for the original inputs. It preserves both
            // qualifier precedence and ambiguity before new roots appear.
            state.register_plan_schema(&merge_schema, MERGE_ORIGINAL_JOIN_PLAN_ID)?;
        }
        let on_condition_source = on_condition.source;
        let on_condition_expr = merge_disambiguate_unqualified_plan_ids(
            on_condition.expr,
            state,
            target_schema,
            source_schema,
            self.config.case_sensitive,
            iceberg_evolution,
        );
        let mut write_fields = target_schema
            .fields()
            .iter()
            .zip(&resolved_target_field_names)
            .map(|(field, name)| field.as_ref().clone().with_name(name))
            .collect::<Vec<_>>();
        if iceberg_evolution {
            self.collect_merge_changes(
                &mut clauses,
                &mut write_fields,
                &merge_schema,
                target_schema,
                source_schema,
                &resolved_target_field_names,
                &resolved_source_field_names,
                target_alias_string.as_deref(),
                &target_metadata.table_name,
                state,
            )
            .await?;
            for index in [MergePathIndex::Canonical, MergePathIndex::Short] {
                let mut paths = HashSet::new();
                for field in &write_fields {
                    self.validate_merge_field_paths(
                        field.data_type(),
                        field.name(),
                        &mut paths,
                        index,
                    )?;
                }
            }
        }
        let (condition_target, bindings) =
            self.merge_read_target(target_schema, &write_fields, state)?;
        if iceberg_evolution {
            self.validate_initial_merge_reads(
                &on_condition_expr,
                &clauses,
                target_schema,
                source_schema,
                &condition_target,
                state,
            )
            .await?;
        }
        let condition_schema = if bindings.is_empty() {
            Arc::clone(&merge_schema)
        } else {
            Arc::new(build_join_schema(
                &condition_target,
                source_schema,
                &JoinType::Inner,
            )?)
        };
        let on_condition = self
            .resolve_expression(on_condition_expr, &condition_schema, state)
            .await?;
        let on_condition = bind_merge_expression(on_condition, &bindings)?;
        if Self::expr_contains_default_column_value(&on_condition)? {
            return Err(PlanError::invalid(
                "DEFAULT is not allowed in a MERGE search condition",
            ));
        }
        validate_merge_condition(&on_condition)?;
        let on_condition = self.analyze_command_predicate(on_condition, &merge_schema)?;
        let (join_key_pairs, residual_predicates, target_only_predicates) =
            analyze_merge_join(&on_condition, &merge_schema, target_schema.clone());

        let (mut matched_clauses, mut not_matched_by_source, mut not_matched_by_target) = self
            .resolve_merge_clauses(
                clauses,
                &condition_schema,
                target_schema.clone(),
                source_schema.clone(),
                &condition_target,
                iceberg_evolution.then_some(write_fields.as_slice()),
                target_alias_string.as_deref(),
                &target_metadata.table_name,
                state,
            )
            .await?;
        for condition in matched_clauses
            .iter_mut()
            .filter_map(|clause| clause.condition.as_mut())
        {
            let bound = bind_merge_expression(condition.expr.clone(), &bindings)?;
            condition.expr = self.analyze_command_predicate(bound, &merge_schema)?;
        }
        for condition in not_matched_by_source
            .iter_mut()
            .filter_map(|clause| clause.condition.as_mut())
        {
            let bound = bind_merge_expression(condition.expr.clone(), &bindings)?;
            condition.expr = self.analyze_command_predicate(bound, target_schema)?;
        }
        for condition in not_matched_by_target
            .iter_mut()
            .filter_map(|clause| clause.condition.as_mut())
        {
            condition.expr =
                self.analyze_command_predicate(condition.expr.clone(), source_schema)?;
        }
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
        if iceberg_evolution {
            // Validate every insert projection, even when the join produces
            // only matched rows. An omitted UPDATE field keeps its old value.
            for clause in &not_matched_by_target {
                let supplied = match &clause.action {
                    MergeNotMatchedByTargetAction::InsertAll => &resolved_source_field_names,
                    MergeNotMatchedByTargetAction::InsertColumns { columns, .. } => columns,
                };
                for (field, name) in target_schema
                    .fields()
                    .iter()
                    .zip(&resolved_target_field_names)
                {
                    if (!field.is_nullable()
                        || ColumnFeatures::from_field(field).is_not_null_constraint())
                        && !supplied
                            .iter()
                            .any(|column| self.merge_names_equal(column, name))
                        && !default_column_exprs
                            .iter()
                            .any(|(column, _)| column == name)
                    {
                        return Err(PlanError::AnalysisError(format!(
                            "[DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS] MERGE INSERT omits required column `{name}` without a default value."
                        )));
                    }
                }
            }
        }
        self.resolve_explicit_merge_defaults(
            &mut matched_clauses,
            &mut not_matched_by_source,
            &mut not_matched_by_target,
            target_schema,
            &resolved_target_field_names,
            &default_column_exprs,
        )?;
        let has_star = matched_clauses
            .iter()
            .any(|clause| matches!(clause.action, MergeMatchedAction::UpdateAll))
            || not_matched_by_target
                .iter()
                .any(|clause| matches!(clause.action, MergeNotMatchedByTargetAction::InsertAll));
        if has_star && !iceberg_evolution {
            self.resolve_merge_star_fields(
                &mut write_fields,
                source_schema,
                &resolved_source_field_names,
                with_schema_evolution,
                None,
            )?;
        }
        self.validate_and_align_explicit_merge_assignment_types(
            &mut matched_clauses,
            &mut not_matched_by_source,
            &mut not_matched_by_target,
            &merge_schema,
            target_schema,
            source_schema,
            &resolved_target_field_names,
            iceberg_evolution.then_some(write_fields.as_slice()),
            &bindings,
        )?;
        let check_constraint_exprs = self
            .resolve_delta_row_level_check_constraints(
                &target_metadata.format,
                &target_metadata.options,
                &target_metadata.partition_by,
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
            merge_nested_type_coercion: self.config.merge_nested_type_coercion,
            case_sensitive: self.config.case_sensitive,
            session_timezone: Arc::clone(&self.config.session_timezone),
            resolved_target_schema: target_schema.clone(),
            resolved_source_schema: source_schema.clone(),
            resolved_target_field_names,
            resolved_source_field_names,
            write_fields: write_fields.into(),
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

    // Only matched updates and inserts contribute schema changes. Collect
    // these in Spark's action order before resolving any expressions whose
    // result depends on the final type of a target column.
    #[expect(clippy::too_many_arguments)]
    async fn collect_merge_changes(
        &self,
        clauses: &mut [spec::MergeClause],
        fields: &mut Vec<Field>,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        source_names: &[String],
        target_alias: Option<&str>,
        target_table_name: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        clauses.sort_by_key(|clause| match clause {
            spec::MergeClause::Matched(_) => 0,
            spec::MergeClause::NotMatchedByTarget(_) => 1,
            spec::MergeClause::NotMatchedBySource(_) => 2,
        });
        // Both stars use the same source. If any INSERT * is present,
        // its projection must be valid independently of matched rows.
        let has_insert_star = clauses.iter().any(|clause| {
            matches!(
                clause,
                spec::MergeClause::NotMatchedByTarget(spec::MergeNotMatchedByTargetClause {
                    action: spec::MergeNotMatchedByTargetAction::InsertAll,
                    ..
                })
            )
        });
        let mut expanded_star = false;
        let empty = Arc::new(DFSchema::empty());
        for clause in clauses.iter() {
            let (assignments, scope, target) = match clause {
                spec::MergeClause::Matched(spec::MergeMatchedClause {
                    action: spec::MergeMatchedAction::UpdateSet(assignments),
                    ..
                }) => (
                    assignments
                        .iter()
                        .map(|(key, value)| (key, value))
                        .collect::<Vec<_>>(),
                    merge_schema,
                    target_schema,
                ),
                spec::MergeClause::NotMatchedByTarget(spec::MergeNotMatchedByTargetClause {
                    action: spec::MergeNotMatchedByTargetAction::InsertColumns { columns, values },
                    ..
                }) => (columns.iter().zip(values).collect(), source_schema, &empty),
                spec::MergeClause::Matched(spec::MergeMatchedClause {
                    action: spec::MergeMatchedAction::UpdateAll,
                    ..
                })
                | spec::MergeClause::NotMatchedByTarget(spec::MergeNotMatchedByTargetClause {
                    action: spec::MergeNotMatchedByTargetAction::InsertAll,
                    ..
                }) if !expanded_star => {
                    // Matched clauses sort first, so the first expanded star
                    // is an update if and only if an UPDATE * is present.
                    let star_kind = MergeAssignmentKind::Star {
                        update: matches!(clause, spec::MergeClause::Matched(_)),
                        insert: has_insert_star,
                    };
                    self.resolve_merge_star_fields(
                        fields,
                        source_schema,
                        source_names,
                        true,
                        Some((target_schema, star_kind)),
                    )?;
                    expanded_star = true;
                    continue;
                }
                _ => continue,
            };
            for (key, value) in assignments {
                let (root, path) = self.merge_update_target(
                    key.clone(),
                    target_alias,
                    target_table_name,
                    target_names,
                    target_schema,
                    None,
                )?;
                let column = self
                    .resolve_merge_column(
                        root,
                        Arc::clone(target_schema),
                        true,
                        target_alias,
                        target_table_name,
                        state,
                    )
                    .await?;
                // GetField contains the physical spelling of the struct child.
                // Spark compares the requested child name on both sides.
                let reference = match value {
                    spec::Expr::Alias { expr, .. } => expr.as_ref(),
                    _ => value,
                };
                let requested = match reference {
                    spec::Expr::UnresolvedAttribute { name, .. } => Some(name.parts()),
                    _ => None,
                };
                let target_exists = target_schema
                    .fields()
                    .iter()
                    .find(|field| {
                        state
                            .get_field_info(field.name())
                            .is_ok_and(|info| info.name() == column)
                    })
                    .and_then(|field| merge_nested_type(field, &path))
                    .is_some();
                if target_exists && !is_merge_schema_proposal_expr(reference) {
                    continue;
                }
                let value = merge_disambiguate_unqualified_plan_ids(
                    value.clone(),
                    state,
                    target,
                    source_schema,
                    self.config.case_sensitive,
                    true,
                );
                let value = match self
                    .resolve_merge_assignment_value(value, scope, state)
                    .await
                {
                    Ok(value) => value,
                    Err(_) if target_exists => continue,
                    Err(err) => return Err(err),
                };
                self.evolve_merge_assignment(
                    fields,
                    &column,
                    &path,
                    &value,
                    key.parts(),
                    requested,
                    target_schema,
                    source_schema,
                    state,
                )?;
            }
        }
        Ok(())
    }

    // In Spark's first pass, an unresolved root may be introduced by
    // evolution. A missing child on an already resolved struct is an error
    // in ON, matched conditions and target-only RHS values. A target-only
    // condition, however, sees the final schema.
    async fn validate_initial_merge_reads(
        &self,
        on: &spec::Expr,
        clauses: &[spec::MergeClause],
        target: &datafusion_common::DFSchemaRef,
        source: &datafusion_common::DFSchemaRef,
        evolved: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        if !target
            .fields()
            .iter()
            .zip(evolved.fields())
            .any(|(old, new)| old.data_type().is_nested() && old.data_type() != new.data_type())
        {
            return Ok(());
        }
        let fields = target
            .iter()
            .chain(evolved.iter().skip(target.fields().len()))
            .map(|(q, field)| (q.cloned(), Arc::clone(field)))
            .collect();
        let initial = Arc::new(DFSchema::new_with_metadata(
            fields,
            evolved.metadata().clone(),
        )?);
        let joined = Arc::new(build_join_schema(&initial, source, &JoinType::Inner)?);
        self.resolve_expression(on.clone(), &joined, state).await?;
        let empty = Arc::new(DFSchema::empty());
        for clause in clauses {
            match clause {
                spec::MergeClause::Matched(spec::MergeMatchedClause {
                    condition: Some(condition),
                    ..
                }) => {
                    let expr = merge_disambiguate_unqualified_plan_ids(
                        condition.expr.clone(),
                        state,
                        target,
                        source,
                        self.config.case_sensitive,
                        true,
                    );
                    self.resolve_expression(expr, &joined, state).await?;
                }
                spec::MergeClause::NotMatchedBySource(spec::MergeNotMatchedBySourceClause {
                    action: spec::MergeNotMatchedBySourceAction::UpdateSet(assignments),
                    ..
                }) => {
                    for (_, value) in assignments {
                        let value = merge_disambiguate_unqualified_plan_ids(
                            value.clone(),
                            state,
                            target,
                            &empty,
                            self.config.case_sensitive,
                            true,
                        );
                        self.resolve_merge_assignment_value(value, &initial, state)
                            .await?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    async fn resolve_merge_clauses(
        &self,
        clauses: Vec<spec::MergeClause>,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        read_target: &datafusion_common::DFSchemaRef,
        evolution: Option<&[Field]>,
        target_alias: Option<&str>,
        target_table_name: &[String],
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
                            merge_schema,
                            target_schema.clone(),
                            source_schema.clone(),
                            evolution,
                            target_alias,
                            target_table_name,
                            state,
                        )
                        .await?,
                    );
                }
                spec::MergeClause::NotMatchedBySource(inner) => {
                    not_matched_by_source.push(
                        self.resolve_merge_not_matched_by_source_clause(
                            inner,
                            read_target,
                            target_schema.clone(),
                            evolution,
                            target_alias,
                            target_table_name,
                            state,
                        )
                        .await?,
                    );
                }
                spec::MergeClause::NotMatchedByTarget(inner) => {
                    not_matched_by_target.push(
                        self.resolve_merge_not_matched_by_target_clause(
                            inner,
                            merge_schema,
                            target_schema.clone(),
                            source_schema.clone(),
                            evolution,
                            target_alias,
                            target_table_name,
                            state,
                        )
                        .await?,
                    );
                }
            }
        }

        Ok((matched, not_matched_by_source, not_matched_by_target))
    }

    #[expect(clippy::too_many_arguments)]
    async fn resolve_merge_matched_clause(
        &self,
        clause: spec::MergeMatchedClause,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        evolution: Option<&[Field]>,
        target_alias: Option<&str>,
        target_table_name: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeMatchedClause> {
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                merge_schema,
                &target_schema,
                &source_schema,
                evolution.is_some(),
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
                        merge_schema,
                        target_schema,
                        &source_schema,
                        evolution,
                        target_alias,
                        target_table_name,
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
        read_target: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        evolution: Option<&[Field]>,
        target_alias: Option<&str>,
        target_table_name: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeNotMatchedBySourceClause> {
        let empty_source_schema = Arc::new(DFSchema::empty());
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                read_target,
                &target_schema,
                &empty_source_schema,
                evolution.is_some(),
                state,
            )
            .await?;
        let action = match clause.action {
            spec::MergeNotMatchedBySourceAction::Delete => MergeNotMatchedBySourceAction::Delete,
            spec::MergeNotMatchedBySourceAction::UpdateSet(assignments) => {
                let assignments = self
                    .resolve_merge_assignments(
                        assignments,
                        read_target,
                        Arc::clone(read_target),
                        &empty_source_schema,
                        evolution,
                        target_alias,
                        target_table_name,
                        state,
                    )
                    .await?;
                MergeNotMatchedBySourceAction::UpdateSet(assignments)
            }
        };
        Ok(MergeNotMatchedBySourceClause { condition, action })
    }

    #[expect(clippy::too_many_arguments)]
    async fn resolve_merge_not_matched_by_target_clause(
        &self,
        clause: spec::MergeNotMatchedByTargetClause,
        _merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: datafusion_common::DFSchemaRef,
        evolution: Option<&[Field]>,
        target_alias: Option<&str>,
        target_table_name: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<MergeNotMatchedByTargetClause> {
        let empty_target_schema = Arc::new(DFSchema::empty());
        let condition = self
            .resolve_merge_optional_condition(
                clause.condition,
                &source_schema,
                &empty_target_schema,
                &source_schema,
                false,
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
                        target_schema.clone(),
                        evolution.is_some(),
                        target_alias,
                        target_table_name,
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

    #[expect(clippy::too_many_arguments)]
    async fn resolve_merge_assignments(
        &self,
        assignments: Vec<(spec::ObjectName, spec::Expr)>,
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        evolution: Option<&[Field]>,
        target_alias: Option<&str>,
        target_table_name: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<MergeAssignment>> {
        let target_names = Self::get_field_names(&target_schema, state)?;
        let mut groups = Vec::<(String, Vec<(Vec<String>, Expr)>)>::new();
        for (column, value) in assignments {
            let (root, path) = if evolution.is_some() {
                self.merge_update_target(
                    column,
                    target_alias,
                    target_table_name,
                    &target_names,
                    state
                        .get_plan_schema(MERGE_TARGET_DEFAULT_PLAN_ID)
                        .unwrap_or(&target_schema),
                    evolution,
                )?
            } else {
                (column, vec![])
            };
            let column = self
                .resolve_merge_column(
                    root,
                    target_schema.clone(),
                    evolution.is_some(),
                    target_alias,
                    target_table_name,
                    state,
                )
                .await?;
            let value = merge_disambiguate_unqualified_plan_ids(
                value,
                state,
                &target_schema,
                source_schema,
                self.config.case_sensitive,
                evolution.is_some(),
            );
            let value = self
                .resolve_merge_assignment_value(value, merge_schema, state)
                .await?;
            if let Some((_, assignments)) = groups
                .iter_mut()
                .find(|(name, _)| self.merge_names_equal(name, &column))
            {
                if assignments.iter().any(|(other, _)| {
                    other
                        .iter()
                        .zip(&path)
                        .all(|(a, b)| self.merge_names_equal(a, b))
                }) {
                    return Err(PlanError::invalid(format!(
                        "Multiple assignments for MERGE target column `{column}`"
                    )));
                }
                assignments.push((path, value));
            } else {
                groups.push((column, vec![(path, value)]));
            }
        }
        groups
            .into_iter()
            .map(|(column, assignments)| {
                let value = if let [(path, value)] = assignments.as_slice()
                    && path.is_empty()
                {
                    value.clone()
                } else {
                    let idx = target_names
                        .iter()
                        .position(|n| n == &column)
                        .ok_or_else(|| {
                            PlanError::invalid(format!(
                                "Cannot resolve MERGE target column `{column}`"
                            ))
                        })?;
                    let target = target_schema.field(idx);
                    let data_type = evolution
                        .and_then(|fields| fields.get(idx))
                        .map_or_else(|| target.data_type(), Field::data_type);
                    rebuild_merge_struct(
                        Expr::Column(Column::from_name(target.name())),
                        data_type,
                        &assignments,
                    )?
                };
                Ok(MergeAssignment { column, value })
            })
            .collect()
    }

    fn merge_update_target(
        &self,
        column: spec::ObjectName,
        target_alias: Option<&str>,
        target_table_name: &[String],
        target_names: &[String],
        target_schema: &DFSchema,
        evolved: Option<&[Field]>,
    ) -> PlanResult<(spec::ObjectName, Vec<String>)> {
        // A name like t.x may reference the existing struct t even when
        // t is the target alias. A qualified original root takes precedence.
        let mut parts = self.merge_target_path(&column, target_alias, target_table_name);
        let original_root = |part: &spec::Identifier| {
            target_names
                .iter()
                .take(target_schema.fields().len())
                .any(|name| self.merge_names_equal(name, part.as_ref()))
        };
        if parts.len() < column.parts().len()
            && !parts.first().is_some_and(original_root)
            && column.parts().first().is_some_and(original_root)
        {
            parts = column.parts();
        }
        let [root, children @ ..] = parts else {
            return Err(PlanError::invalid("Empty MERGE assignment target"));
        };
        let Some(idx) = target_names
            .iter()
            .position(|n| self.merge_names_equal(n, root.as_ref()))
        else {
            return Ok((column, vec![]));
        };
        let mut path = Vec::with_capacity(children.len());
        let mut data_type = evolved
            .map_or_else(|| target_schema.field(idx).as_ref(), |fields| &fields[idx])
            .data_type();
        for (i, part) in children.iter().enumerate() {
            let DataType::Struct(fields) = data_type else {
                return Err(PlanError::invalid(
                    "Nested MERGE assignment requires a struct",
                ));
            };
            if let Some(field) = fields
                .iter()
                .find(|f| self.merge_names_equal(f.name(), part.as_ref()))
            {
                path.push(field.name().clone());
                data_type = field.data_type();
            } else if evolved.is_none() && i + 1 == children.len() {
                path.push(part.as_ref().to_string());
            } else {
                return Err(PlanError::invalid(
                    "Cannot resolve nested MERGE target field",
                ));
            }
        }
        Ok((spec::ObjectName::bare(root.clone()), path))
    }

    // An unresolved assignment must qualify independently, even if another clause
    // would add the same field. Compare the resolved paths before inserting casts.
    #[expect(clippy::too_many_arguments)]
    fn evolve_merge_assignment(
        &self,
        fields: &mut Vec<Field>,
        column: &str,
        path: &[String],
        value: &Expr,
        requested_key: &[spec::Identifier],
        requested: Option<&[spec::Identifier]>,
        target_schema: &DFSchema,
        source_schema: &DFSchema,
        state: &PlanResolverState,
    ) -> PlanResult<()> {
        let original_field = target_schema.fields().iter().find(|field| {
            state
                .get_field_info(field.name())
                .is_ok_and(|info| info.name() == column)
        });
        let target_type = original_field.and_then(|field| merge_nested_type(field, path));
        let mut requested_key = requested_key.iter().rev();
        let mut requested = requested.unwrap_or_default().iter().rev();
        let mut exact_target = true;
        // Spark discards one outer Alias on an extracted field in an
        // assignment. The complete GetField chain must still match below.
        let value = match value {
            Expr::Alias(alias) if !path.is_empty() => alias.expr.as_ref(),
            _ => value,
        };
        let source = path.iter().rev().try_fold(value, |source, part| {
            let Expr::ScalarFunction(function) = source else {
                return None;
            };
            let [child, Expr::Literal(ScalarValue::Utf8(Some(name)), _)] = function.args.as_slice()
            else {
                return None;
            };
            let key = requested_key.next()?.as_ref();
            exact_target &= key == part;
            let requested = requested.next().map_or(name.as_str(), |id| id.as_ref());
            (function.func.inner().is::<GetFieldFunc>()
                && requested == key
                && self.merge_names_equal(name, part))
            .then_some(child)
        });
        let root = requested_key.next().map_or(column, |part| part.as_ref());
        exact_target &= root == column;
        let source_index = match source {
            Some(Expr::Column(source))
                if state.get_field_info(&source.name).is_ok_and(|info| {
                    self.merge_names_equal(info.name(), column)
                        && requested.next().map_or(info.name(), |part| part.as_ref()) == root
                }) =>
            {
                source_schema.index_of_column(source).ok()
            }
            _ => None,
        };
        let Some(source_index) = source_index else {
            if target_type.is_none() {
                let name = std::iter::once(column)
                    .chain(path.iter().map(String::as_str))
                    .collect::<Vec<_>>()
                    .join(".");
                return Err(PlanError::invalid(format!(
                    "Cannot resolve MERGE target column `{name}`"
                )));
            }
            return Ok(());
        };
        let data_type = value.get_type(source_schema)?;
        self.validate_merge_field_paths(
            &data_type,
            column,
            &mut HashSet::new(),
            MergePathIndex::Source,
        )?;
        let source_leaf =
            path.iter()
                .try_fold(source_schema.field(source_index).as_ref(), |field, part| {
                    let DataType::Struct(children) = field.data_type() else {
                        return None;
                    };
                    children
                        .iter()
                        .find(|child| self.merge_names_equal(child.name(), part))
                        .map(Arc::as_ref)
                });
        let leaf_metadata = source_leaf
            .map(preserve_logical_type_metadata)
            .unwrap_or_default();
        let candidate = if let Some((last, parents)) = path.split_last() {
            let mut field = Field::new(last, data_type, true).with_metadata(leaf_metadata);
            for part in parents.iter().rev() {
                field = Field::new(part, DataType::Struct(vec![field].into()), true);
            }
            Field::new(column, DataType::Struct(vec![field].into()), true)
        } else {
            Field::new(column, data_type, true).with_metadata(leaf_metadata)
        };
        if let Some(field) = fields
            .iter_mut()
            .find(|field| self.merge_names_equal(field.name(), column))
        {
            if let Some(initial) = original_field {
                // A lookup may fold case. Iceberg needs the stored spelling
                // if this assignment changes the original physical schema.
                if !exact_target
                    && evolve_row_level_field(
                        initial,
                        &candidate,
                        self.config.case_sensitive,
                        true,
                    )?
                    .data_type()
                        != initial.data_type()
                {
                    return Err(PlanError::invalid(format!(
                        "Cannot change column type for a differently cased field in `{column}`"
                    )));
                }
                self.validate_merge_added_names(
                    initial.data_type(),
                    field.data_type(),
                    candidate.data_type(),
                )?;
            } else if field.name() != column {
                return Err(PlanError::invalid(format!(
                    "Ambiguous new MERGE field `{column}`"
                )));
            }
            *field = evolve_row_level_field(field, &candidate, self.config.case_sensitive, true)?;
        } else {
            fields.push(evolved_new_field(&candidate));
        }
        Ok(())
    }

    // Names of existing children resolve according to the session setting.
    // Independent proposals for a new child must agree on its spelling.
    fn validate_merge_added_names(
        &self,
        original: &DataType,
        current: &DataType,
        candidate: &DataType,
    ) -> PlanResult<()> {
        let (DataType::Struct(old), DataType::Struct(fields), DataType::Struct(incoming)) =
            (original, current, candidate)
        else {
            return Ok(());
        };
        for child in incoming {
            let Some(existing) = fields
                .iter()
                .find(|f| self.merge_names_equal(f.name(), child.name()))
            else {
                continue;
            };
            if let Some((_, initial)) = old.find(existing.name()) {
                self.validate_merge_added_names(
                    initial.data_type(),
                    existing.data_type(),
                    child.data_type(),
                )?;
            } else if existing.name() != child.name() {
                return Err(PlanError::invalid(format!(
                    "Ambiguous new MERGE fields `{}` and `{}`",
                    existing.name(),
                    child.name()
                )));
            }
        }
        Ok(())
    }

    async fn resolve_merge_columns(
        &self,
        columns: Vec<spec::ObjectName>,
        target_schema: datafusion_common::DFSchemaRef,
        with_schema_evolution: bool,
        target_alias: Option<&str>,
        target_table_name: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<String>> {
        let mut out = Vec::with_capacity(columns.len());
        let mut assigned_columns = HashSet::with_capacity(columns.len());
        for column in columns {
            let resolved_column = self
                .resolve_merge_column(
                    column,
                    target_schema.clone(),
                    with_schema_evolution,
                    target_alias,
                    target_table_name,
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
                false,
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
        target_schema: datafusion_common::DFSchemaRef,
        with_schema_evolution: bool,
        target_alias: Option<&str>,
        target_table_name: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<String> {
        let expr = spec::Expr::UnresolvedAttribute {
            name: column.clone(),
            plan_id: None,
            is_metadata_column: false,
        };
        match self.resolve_expression(expr, &target_schema, state).await {
            Ok(Expr::Column(column)) => Ok(state.get_field_info(&column.name)?.name().to_string()),
            Ok(_) => Err(PlanError::invalid(
                "MERGE assignments must reference columns only",
            )),
            Err(error) => {
                if with_schema_evolution
                    && let [evolved_name] =
                        self.merge_target_path(&column, target_alias, target_table_name)
                {
                    Ok(evolved_name.as_ref().to_string())
                } else {
                    Err(error)
                }
            }
        }
    }

    fn merge_target_path<'a>(
        &self,
        column: &'a spec::ObjectName,
        target_alias: Option<&str>,
        target_table_name: &[String],
    ) -> &'a [spec::Identifier] {
        let parts = column.parts();
        if let Some(alias) = target_alias {
            if parts.len() > 1 && self.merge_names_equal(parts[0].as_ref(), alias) {
                return &parts[1..];
            }
        } else {
            for len in (1..=target_table_name.len().min(parts.len().saturating_sub(1))).rev() {
                let suffix = &target_table_name[target_table_name.len() - len..];
                if parts[..len]
                    .iter()
                    .zip(suffix)
                    .all(|(a, b)| self.merge_names_equal(a.as_ref(), b))
                {
                    return &parts[len..];
                }
            }
        }
        parts
    }

    fn table_property_bool(
        options: &[sail_common_datafusion::datasource::OptionLayer],
        key: &str,
    ) -> Option<bool> {
        let mut value: Option<&str> = None;
        for layer in options {
            if let sail_common_datafusion::datasource::OptionLayer::TablePropertyList { items }
            | sail_common_datafusion::datasource::OptionLayer::OptionList { items } = layer
            {
                for (k, v) in items {
                    if k.eq_ignore_ascii_case(key) {
                        value = Some(v.as_str());
                    }
                }
            }
        }
        value.and_then(|v| {
            if v.eq_ignore_ascii_case("true") {
                Some(true)
            } else if v.eq_ignore_ascii_case("false") {
                Some(false)
            } else {
                None
            }
        })
    }

    // The target scan still reads the old schema. Bind new fields to typed
    // NULLs and project evolved structs by name before evaluating predicates.
    fn merge_read_target(
        &self,
        target_schema: &datafusion_common::DFSchemaRef,
        fields: &[Field],
        state: &mut PlanResolverState,
    ) -> PlanResult<(datafusion_common::DFSchemaRef, HashMap<String, Expr>)> {
        let qualifier = target_schema.iter().find_map(|(q, _)| q).cloned();
        let mut columns = Vec::with_capacity(fields.len());
        let mut bindings = HashMap::new();
        for (idx, field) in fields.iter().enumerate() {
            let value = if let Some(original) = target_schema.fields().get(idx) {
                let (q, _) = target_schema.qualified_field(idx);
                if fields_have_same_logical_type(field, original) {
                    columns.push((q.cloned(), Arc::clone(original)));
                    continue;
                }
                align_row_level_value(
                    Expr::Column(Column::from_name(original.name())),
                    original.as_ref(),
                    field,
                    self.config.case_sensitive,
                    StructFieldAlignment::FillMissingWithNull,
                )?
            } else {
                lit(ScalarValue::try_new_null(field.data_type())?)
            };
            let id = if let Some(original) = target_schema.fields().get(idx) {
                original.name().clone()
            } else {
                let id = state.register_field_name(field.name());
                state.register_plan_id_for_field(&id, MERGE_TARGET_DEFAULT_PLAN_ID)?;
                id
            };
            columns.push((qualifier.clone(), Arc::new(field.clone().with_name(&id))));
            bindings.insert(id, value);
        }
        if bindings.is_empty() {
            return Ok((Arc::clone(target_schema), bindings));
        }
        let schema = DFSchema::new_with_metadata(columns, target_schema.metadata().clone())?;
        Ok((Arc::new(schema), bindings))
    }

    async fn resolve_merge_optional_condition(
        &self,
        expression: Option<spec::ExprWithSource>,
        schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        bind_initial_paths: bool,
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
                            bind_initial_paths,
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
            name.to_ascii_lowercase()
        }
    }

    fn merge_names_equal(&self, left: &str, right: &str) -> bool {
        if self.config.case_sensitive {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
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
                    .any(|assignment| assignment.column == *name)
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
                        if let Some(index) = columns.iter().position(|column| column == name) {
                            if Self::expr_contains_default_column_value(&values[index])? {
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

    fn resolve_merge_star_fields(
        &self,
        fields: &mut Vec<Field>,
        source_schema: &datafusion_common::DFSchemaRef,
        source_names: &[String],
        with_schema_evolution: bool,
        evolution: Option<(&DFSchema, MergeAssignmentKind)>,
    ) -> PlanResult<()> {
        let (original, star_kind) = evolution.unzip();
        let widen_types = original.is_some();
        if widen_types {
            let mut seen = HashSet::with_capacity(source_names.len());
            for (name, field) in source_names.iter().zip(source_schema.fields()) {
                self.validate_merge_field_paths(
                    field.data_type(),
                    name,
                    &mut seen,
                    MergePathIndex::Source,
                )?;
            }
        }
        for (index, target_field) in fields.iter_mut().enumerate() {
            let Some(source_index) = source_names
                .iter()
                .position(|source_name| self.merge_names_equal(source_name, target_field.name()))
            else {
                if with_schema_evolution
                    || ColumnFeatures::from_field(target_field)
                        .generation_expression()
                        .is_some()
                {
                    continue;
                }
                return Err(PlanError::invalid(format!(
                    "Cannot resolve source column `{}` for MERGE * action without schema evolution",
                    target_field.name()
                )));
            };
            let source_field = source_schema.field(source_index);
            if original.is_some_and(|schema| index >= schema.fields().len())
                && &source_names[source_index] != target_field.name()
            {
                return Err(PlanError::invalid(format!(
                    "Ambiguous new MERGE field `{}`",
                    target_field.name()
                )));
            }
            if with_schema_evolution
                && (!widen_types || &source_names[source_index] == target_field.name())
            {
                if let Some(initial) = original.and_then(|schema| schema.fields().get(index)) {
                    self.validate_merge_added_names(
                        initial.data_type(),
                        target_field.data_type(),
                        source_field.data_type(),
                    )?;
                }
                *target_field = evolve_row_level_field(
                    target_field,
                    source_field,
                    self.config.case_sensitive,
                    widen_types,
                )?;
            }
            self.validate_store_assignment_type_with_evolution(
                source_field.as_ref(),
                target_field,
                target_field.name(),
                star_kind.map(|kind| MergeEvolutionAssignment {
                    kind,
                    allow_missing_fields: self.config.merge_nested_type_coercion,
                }),
            )?;
        }
        if with_schema_evolution {
            for (name, field) in source_names.iter().zip(source_schema.fields()) {
                if !fields
                    .iter()
                    .any(|target| self.merge_names_equal(target.name(), name))
                {
                    let added = if widen_types {
                        evolved_new_field(field)
                    } else {
                        field.as_ref().clone().with_nullable(true)
                    };
                    fields.push(added.with_name(name));
                }
            }
        }
        Ok(())
    }

    // Iceberg's IndexByName joins field components with dots, even for
    // literal dotted identifiers. A collision can hide a newly written field.
    fn validate_merge_field_paths(
        &self,
        data_type: &DataType,
        path: &str,
        seen: &mut HashSet<String>,
        index: MergePathIndex,
    ) -> PlanResult<()> {
        // Iceberg stores both narrow integer types as INT. Accepting the
        // addition would make the same direct assignment fail on replay.
        if matches!(index, MergePathIndex::Canonical)
            && matches!(data_type, DataType::Int8 | DataType::Int16)
        {
            return Err(PlanError::invalid(format!(
                "Cannot add Iceberg MERGE column `{path}` with type {data_type}. Cast the source field to INT"
            )));
        }
        if !seen.insert(self.merge_name_key(path)) {
            return Err(PlanError::invalid(format!(
                "Ambiguous source column `{path}` for MERGE schema evolution"
            )));
        }
        // IndexByName also resolves array-of-struct and map-of-struct
        // children by their short paths, omitting element or value.
        let data_type = if matches!(index, MergePathIndex::Short) {
            list_element_field(data_type)
                .map(|f| f.data_type())
                .or_else(|| map_fields(data_type).map(|(_, value)| value.data_type()))
                .filter(|ty| matches!(ty, DataType::Struct(_)))
                .unwrap_or(data_type)
        } else {
            data_type
        };
        if let DataType::Struct(fields) = data_type {
            for field in fields {
                self.validate_merge_field_paths(
                    field.data_type(),
                    &format!("{path}.{}", field.name()),
                    seen,
                    index,
                )?;
            }
        } else if let Some(element) = list_element_field(data_type) {
            self.validate_merge_field_paths(
                element.data_type(),
                &format!("{path}.element"),
                seen,
                index,
            )?;
        } else if let Some((key, value)) = map_fields(data_type) {
            self.validate_merge_field_paths(key.data_type(), &format!("{path}.key"), seen, index)?;
            self.validate_merge_field_paths(
                value.data_type(),
                &format!("{path}.value"),
                seen,
                index,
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
                    if let Some(target_index) = target_names.iter().position(|name| name == column)
                    {
                        if let Some(default) = self.resolve_merge_default_value(
                            value,
                            target_index,
                            target_schema,
                            target_names,
                            default_column_exprs,
                        )? {
                            *value = default;
                        }
                    } else if Self::expr_contains_default_column_value(value)? {
                        if !Self::is_default_column_value_expr(value) {
                            return Err(PlanError::invalid(
                                "DEFAULT must be a standalone MERGE assignment value",
                            ));
                        }
                        *value = lit(ScalarValue::Null);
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
            if let Some(target_index) = target_names
                .iter()
                .position(|name| name == &assignment.column)
            {
                if let Some(default) = self.resolve_merge_default_value(
                    &assignment.value,
                    target_index,
                    target_schema,
                    target_names,
                    default_column_exprs,
                )? {
                    assignment.value = default;
                }
            } else if Self::expr_contains_default_column_value(&assignment.value)? {
                if !Self::is_default_column_value_expr(&assignment.value) {
                    return Err(PlanError::invalid(
                        "DEFAULT must be a standalone MERGE assignment value",
                    ));
                }
                assignment.value = lit(ScalarValue::Null);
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
        Ok(Some(lit(ScalarValue::try_from(target_field.data_type())?)))
    }

    #[expect(clippy::too_many_arguments)]
    fn validate_and_align_explicit_merge_assignment_types(
        &self,
        matched_clauses: &mut [MergeMatchedClause],
        not_matched_by_source_clauses: &mut [MergeNotMatchedBySourceClause],
        not_matched_by_target_clauses: &mut [MergeNotMatchedByTargetClause],
        merge_schema: &datafusion_common::DFSchemaRef,
        target_schema: &datafusion_common::DFSchemaRef,
        source_schema: &datafusion_common::DFSchemaRef,
        target_names: &[String],
        evolved: Option<&[Field]>,
        bindings: &HashMap<String, Expr>,
    ) -> PlanResult<()> {
        let align_assignment = |column: &str,
                                value: &mut Expr,
                                value_schema: &datafusion_common::DFSchemaRef|
         -> PlanResult<()> {
            *value = bind_merge_expression(value.clone(), bindings)?;
            let (_, write_field) = value.to_field(value_schema)?;
            let field = match evolved {
                Some(fields) => fields
                    .iter()
                    .find(|field| self.merge_names_equal(field.name(), column)),
                None => target_names
                    .iter()
                    .position(|name| name == column)
                    .map(|idx| target_schema.field(idx).as_ref()),
            }
            .ok_or_else(|| {
                PlanError::invalid(format!("Cannot resolve MERGE target column `{column}`"))
            })?;
            self.validate_store_assignment_type_with_evolution(
                write_field.as_ref(),
                field,
                column,
                evolved.map(|_| MergeEvolutionAssignment {
                    kind: MergeAssignmentKind::Explicit,
                    allow_missing_fields: self.config.merge_nested_type_coercion,
                }),
            )?;
            *value = align_row_level_value(
                value.clone(),
                write_field.as_ref(),
                field,
                self.config.case_sensitive,
                if evolved.is_some() {
                    StructFieldAlignment::Evolve
                } else {
                    StructFieldAlignment::Exact
                },
            )?;
            Ok(())
        };

        for clause in matched_clauses {
            if let MergeMatchedAction::UpdateSet(assignments) = &mut clause.action {
                for assignment in assignments {
                    align_assignment(&assignment.column, &mut assignment.value, merge_schema)?;
                }
            }
        }
        for clause in not_matched_by_source_clauses {
            if let MergeNotMatchedBySourceAction::UpdateSet(assignments) = &mut clause.action {
                for assignment in assignments {
                    align_assignment(&assignment.column, &mut assignment.value, target_schema)?;
                }
            }
        }
        for clause in not_matched_by_target_clauses {
            if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } =
                &mut clause.action
            {
                for (column, value) in columns.iter().zip(values.iter_mut()) {
                    align_assignment(column, value, source_schema)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_store_assignment_type(
        &self,
        write_field: &Field,
        target_field: &Field,
        target_name: &str,
    ) -> PlanResult<()> {
        self.validate_store_assignment_type_with_evolution(
            write_field,
            target_field,
            target_name,
            None,
        )
    }

    fn validate_store_assignment_type_with_evolution(
        &self,
        write_field: &Field,
        target_field: &Field,
        target_name: &str,
        evolution: Option<MergeEvolutionAssignment>,
    ) -> PlanResult<()> {
        if store_assignment_compatible(
            write_field,
            target_field,
            self.config.store_assignment_policy,
            self.config.case_sensitive,
            evolution,
        ) {
            Ok(())
        } else {
            Err(PlanError::AnalysisError(format!(
                "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{target_name}` \"{}\" to \"{}\".",
                write_field.data_type(),
                target_field.data_type(),
            )))
        }
    }
}

fn is_merge_schema_proposal_expr(expr: &spec::Expr) -> bool {
    match expr {
        spec::Expr::UnresolvedAttribute { .. } => true,
        spec::Expr::UnresolvedExtractValue { child, .. } => is_merge_schema_proposal_expr(child),
        _ => false,
    }
}

fn preserve_logical_type_metadata(source: &Field) -> HashMap<String, String> {
    source
        .metadata()
        .iter()
        .filter(|(key, _)| TYPE_METADATA_KEYS.contains(&key.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn merge_nested_type<'a>(field: &'a Field, path: &[String]) -> Option<&'a DataType> {
    path.iter().try_fold(field.data_type(), |data_type, part| {
        let DataType::Struct(fields) = data_type else {
            return None;
        };
        fields.find(part).map(|(_, child)| child.data_type())
    })
}

fn bind_merge_expression(condition: Expr, bindings: &HashMap<String, Expr>) -> PlanResult<Expr> {
    if bindings.is_empty() {
        return Ok(condition);
    }
    Ok(condition
        .transform_up(|expr| {
            if let Expr::Column(column) = &expr
                && let Some(value) = bindings.get(&column.name)
            {
                return Ok(Transformed::yes(value.clone()));
            }
            Ok(Transformed::no(expr))
        })?
        .data)
}

fn rebuild_merge_struct(
    target: Expr,
    data_type: &DataType,
    assignments: &[(Vec<String>, Expr)],
) -> PlanResult<Expr> {
    let DataType::Struct(fields) = data_type else {
        return Err(PlanError::invalid(
            "Nested MERGE assignment requires a struct",
        ));
    };
    let mut names = Vec::new();
    let mut values = Vec::new();
    for field in fields {
        let original = get_field().call(vec![target.clone(), lit(field.name().clone())]);
        let children = assignments
            .iter()
            .filter(|(path, _)| path.first() == Some(field.name()))
            .map(|(path, value)| (path[1..].to_vec(), value.clone()))
            .collect::<Vec<_>>();
        let child = match children.as_slice() {
            [] => original,
            [(path, value)] if path.is_empty() => value.clone(),
            _ => rebuild_merge_struct(original, field.data_type(), &children)?,
        };
        names.push(field.name().clone());
        values.push(child);
    }
    Ok(ScalarUDF::from(StructFromFields::new(names)).call(values))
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

#[derive(Clone, Copy)]
enum MergePathIndex {
    Source,
    Canonical,
    Short,
}

#[derive(Clone, Copy)]
enum MergeAssignmentKind {
    Star { update: bool, insert: bool },
    Explicit,
}

#[derive(Clone, Copy)]
struct MergeEvolutionAssignment {
    kind: MergeAssignmentKind,
    allow_missing_fields: bool,
}

fn time_unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

fn is_lossy_temporal_narrowing(write_field: &Field, target_field: &Field) -> bool {
    match (write_field.data_type(), target_field.data_type()) {
        (DataType::Timestamp(write_unit, _), DataType::Timestamp(target_unit, _)) => {
            time_unit_rank(*write_unit) > time_unit_rank(*target_unit)
        }
        (DataType::Time32(_) | DataType::Time64(_), DataType::Time32(_) | DataType::Time64(_)) => {
            matches!(
                (
                    field_time_precision(write_field),
                    field_time_precision(target_field)
                ),
                (Some(w), Some(t)) if w > t
            )
        }
        _ => false,
    }
}

/// Enforces Spark `SPARK-57303` (timestamp unit narrowing) and `SPARK-57585` (`TIME(p)` narrowing)
/// recursively across encoded (`Dictionary`/`RunEndEncoded`) and nested container fields.
pub(super) fn validate_temporal_store_assignment_narrowing(
    write_field: &Field,
    target_field: &Field,
    target_name: &str,
    case_sensitive: bool,
) -> PlanResult<()> {
    let write = unwrap_encoded_field(write_field);
    let target = unwrap_encoded_field(target_field);
    if is_lossy_temporal_narrowing(&write, &target) {
        return Err(PlanError::AnalysisError(format!(
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{target_name}` \"{}\" to \"{}\".",
            write_field.data_type(),
            target_field.data_type(),
        )));
    }
    if let (Some(wf), Some(tf)) = (
        list_element_field(write.data_type()),
        list_element_field(target.data_type()),
    ) {
        return validate_temporal_store_assignment_narrowing(
            wf.as_ref(),
            tf.as_ref(),
            target_name,
            case_sensitive,
        );
    }
    if let (Some((wk, wv)), Some((tk, tv))) = (
        map_fields(write.data_type()),
        map_fields(target.data_type()),
    ) {
        validate_temporal_store_assignment_narrowing(wk, tk, target_name, case_sensitive)?;
        return validate_temporal_store_assignment_narrowing(wv, tv, target_name, case_sensitive);
    }
    if let (DataType::Struct(w_fields), DataType::Struct(t_fields)) =
        (write.data_type(), target.data_type())
    {
        let names_eq = |left: &str, right: &str| {
            if case_sensitive {
                left == right
            } else {
                left.eq_ignore_ascii_case(right)
            }
        };
        let all_match_by_name = w_fields
            .iter()
            .all(|wf| t_fields.iter().any(|tf| names_eq(wf.name(), tf.name())));
        if all_match_by_name {
            for wf in w_fields {
                if let Some(tf) = t_fields.iter().find(|tf| names_eq(wf.name(), tf.name())) {
                    validate_temporal_store_assignment_narrowing(
                        wf.as_ref(),
                        tf.as_ref(),
                        target_name,
                        case_sensitive,
                    )?;
                }
            }
        } else if w_fields.len() == t_fields.len() {
            for (wf, tf) in w_fields.iter().zip(t_fields.iter()) {
                validate_temporal_store_assignment_narrowing(
                    wf.as_ref(),
                    tf.as_ref(),
                    target_name,
                    case_sensitive,
                )?;
            }
        }
    }
    Ok(())
}

fn store_assignment_compatible(
    write_field: &Field,
    target_field: &Field,
    policy: StoreAssignmentPolicy,
    case_sensitive: bool,
    evolution: Option<MergeEvolutionAssignment>,
) -> bool {
    let write = unwrap_encoded_field(write_field);
    let target = unwrap_encoded_field(target_field);
    let write_type = write.data_type();
    let target_type = target.data_type();
    if write_type.is_null() {
        // A null literal can be cast to a nested type too. An evolving UPDATE *
        // with nested coercion instead needs a source struct to expand its fields.
        return !evolution.is_some_and(|e| {
            e.allow_missing_fields
                && matches!(e.kind, MergeAssignmentKind::Star { update: true, .. })
                && matches!(target_type, DataType::Struct(_))
        });
    }
    if evolution.is_some() {
        // Iceberg exposes BINARY columns as LargeBinary, while literals
        // have Binary storage. These are the same Spark type.
        let variable_binary = |ty: &DataType| {
            matches!(
                ty,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            )
        };
        if variable_binary(write_type) && variable_binary(target_type) {
            return true;
        }
    }

    // Updating a collection replaces every element. No sibling values can
    // be inherited from the old collection, even for an UPDATE star.
    let collection = evolution.map(|policy| MergeEvolutionAssignment {
        kind: MergeAssignmentKind::Explicit,
        ..policy
    });
    if let (Some(write_elem), Some(target_elem)) = (
        list_element_field(write_type),
        list_element_field(target_type),
    ) {
        return resolvable_nullability(write_elem.is_nullable(), target_elem.is_nullable())
            && store_assignment_compatible(
                write_elem.as_ref(),
                target_elem.as_ref(),
                policy,
                case_sensitive,
                collection,
            );
    }

    if let (Some((write_key, write_value)), Some((target_key, target_value))) =
        (map_fields(write_type), map_fields(target_type))
    {
        return resolvable_nullability(write_value.is_nullable(), target_value.is_nullable())
            && store_assignment_compatible(
                write_key,
                target_key,
                policy,
                case_sensitive,
                collection,
            )
            && store_assignment_compatible(
                write_value,
                target_value,
                policy,
                case_sensitive,
                collection,
            );
    }

    if let (DataType::Struct(write_fields), DataType::Struct(target_fields)) =
        (write_type, target_type)
    {
        let allow_missing_fields = evolution.is_some_and(|e| e.allow_missing_fields);
        let preserves_target = evolution.is_some_and(|e| {
            matches!(
                e.kind,
                MergeAssignmentKind::Star {
                    update: true,
                    insert: false
                }
            )
        });
        if !allow_missing_fields && write_fields.len() != target_fields.len() {
            return false;
        }
        let field_names_eq = |left: &str, right: &str| {
            if case_sensitive {
                left == right
            } else {
                left.eq_ignore_ascii_case(right)
            }
        };
        let all_write_fields_valid = write_fields.iter().all(|write_child| {
            let mut matching_targets = target_fields
                .iter()
                .filter(|target_child| field_names_eq(write_child.name(), target_child.name()));
            let Some(target_child) = matching_targets.next() else {
                return false;
            };
            matching_targets.next().is_none()
                // Iceberg evolution casts the rebuilt struct to the final
                // schema. Check required children on actual non-null rows.
                && (evolution.is_some()
                    || resolvable_nullability(
                        write_child.is_nullable(),
                        target_child.is_nullable(),
                    ))
                && store_assignment_compatible(
                    write_child.as_ref(),
                    target_child.as_ref(),
                    policy,
                    case_sensitive,
                    evolution,
                )
        });
        if !all_write_fields_valid {
            return false;
        }
        return target_fields.iter().all(|target_child| {
            let mut matching_fields = write_fields
                .iter()
                .filter(|write_child| field_names_eq(write_child.name(), target_child.name()));
            match matching_fields.next() {
                Some(_) => matching_fields.next().is_none(),
                None => allow_missing_fields && (preserves_target || target_child.is_nullable()),
            }
        });
    }

    if is_nested_type(write_type) || is_nested_type(target_type) {
        return false;
    }

    match policy {
        StoreAssignmentPolicy::Ansi => ansi_store_assignment_compatible(&write, &target),
        StoreAssignmentPolicy::Strict => strict_store_assignment_compatible(&write, &target),
        StoreAssignmentPolicy::Legacy => false,
    }
}

fn list_element_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::LargeListView(field) => Some(field),
        _ => None,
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
    )
}

fn resolvable_nullability(write_nullable: bool, target_nullable: bool) -> bool {
    !write_nullable || target_nullable
}

fn ansi_store_assignment_compatible(write_field: &Field, target_field: &Field) -> bool {
    let write_type = write_field.data_type();
    let target_type = target_field.data_type();
    if is_lossy_temporal_narrowing(write_field, target_field) {
        return false;
    }
    if matches!(
        (write_type, target_type),
        (
            DataType::Time32(_) | DataType::Time64(_),
            DataType::Time32(_) | DataType::Time64(_)
        )
    ) {
        return true;
    }
    fields_have_same_logical_type(write_field, target_field)
        || (is_numeric_type(write_type) && is_numeric_type(target_type))
        || (is_atomic_type(write_type) && is_string_type(target_type))
        || (is_interval_type(write_type) && is_string_type(target_type))
        || (is_datetime_type(write_type) && is_datetime_type(target_type))
}

pub(super) fn strict_store_assignment_compatible(
    write_field: &Field,
    target_field: &Field,
) -> bool {
    let write = unwrap_encoded_field(write_field);
    let target = unwrap_encoded_field(target_field);
    let write_type = write.data_type();
    let target_type = target.data_type();
    if is_lossy_temporal_narrowing(&write, &target) {
        return false;
    }
    if matches!(
        (write_type, target_type),
        (
            DataType::Time32(_) | DataType::Time64(_),
            DataType::Time32(_) | DataType::Time64(_)
        )
    ) {
        return true;
    }
    fields_have_same_logical_type(&write, &target)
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

fn merge_schema_has_root(
    schema: &DFSchema,
    state: &PlanResolverState,
    parts: &[spec::Identifier],
    case_sensitive: bool,
) -> bool {
    let mut qualifier = Vec::new();
    for part in parts {
        let root = part.as_ref();
        let requested = (!qualifier.is_empty()).then_some(&qualifier);
        if schema.iter().any(|(q, field)| {
            qualifier_matches(requested, q, case_sensitive, state)
                && state.get_field_info(field.name()).is_ok_and(|info| {
                    (!info.is_hidden() || requested.is_some())
                        && info.matches(root, None)
                        && (!case_sensitive || info.name() == root)
                })
        }) {
            return true;
        }
        qualifier.push(root.to_string());
    }
    false
}

/// Disambiguate unqualified MERGE references against the target and source schemas.
pub(super) fn merge_disambiguate_unqualified_plan_ids(
    expr: spec::Expr,
    state: &mut PlanResolverState,
    target_schema: &datafusion_common::DFSchemaRef,
    source_schema: &datafusion_common::DFSchemaRef,
    case_sensitive: bool,
    bind_initial_paths: bool,
) -> spec::Expr {
    use spec::Expr;

    match expr {
        Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column,
        } => {
            let plan_id = name.parts().first().and_then(|root| {
                let root = root.as_ref();
                if bind_initial_paths && state.resolve_lambda_parameter(root).is_some() {
                    return None;
                }
                let has_root = |schema: &DFSchema| {
                    merge_schema_has_root(schema, state, name.parts(), case_sensitive)
                };
                if name.parts().len() == 1 {
                    return if has_root(target_schema) {
                        Some(MERGE_TARGET_DEFAULT_PLAN_ID)
                    } else {
                        has_root(source_schema).then_some(MERGE_SOURCE_DEFAULT_PLAN_ID)
                    };
                }
                if !bind_initial_paths {
                    return None;
                }
                // A new target column x must not redirect an existing
                // nested reference t.x to a qualified column of alias t.
                // Unresolved roots can still bind to the evolved schema.
                let original = if source_schema.fields().is_empty() {
                    MERGE_TARGET_DEFAULT_PLAN_ID
                } else {
                    MERGE_ORIGINAL_JOIN_PLAN_ID
                };
                has_root(state.get_plan_schema(original)?).then_some(MERGE_ORIGINAL_JOIN_PLAN_ID)
            });
            Expr::UnresolvedAttribute {
                name,
                plan_id,
                is_metadata_column,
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
                        bind_initial_paths,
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
                bind_initial_paths,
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
                bind_initial_paths,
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
                bind_initial_paths,
            )),
            ..sort
        }),
        Expr::LambdaFunction {
            function,
            arguments,
        } => {
            let params = arguments
                .iter()
                .filter_map(|arg| {
                    let [name] = arg.name.parts() else {
                        return None;
                    };
                    Some((name.as_ref().to_string(), None))
                })
                .collect();
            let mut scope = state.enter_lambda_scope(params);
            Expr::LambdaFunction {
                function: Box::new(merge_disambiguate_unqualified_plan_ids(
                    *function,
                    scope.state(),
                    target_schema,
                    source_schema,
                    case_sensitive,
                    bind_initial_paths,
                )),
                arguments,
            }
        }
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
                bind_initial_paths,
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
                bind_initial_paths,
            )),
            extraction: Box::new(merge_disambiguate_unqualified_plan_ids(
                *extraction,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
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
                bind_initial_paths,
            )),
            field_name,
            value_expression: value_expression.map(|v| {
                Box::new(merge_disambiguate_unqualified_plan_ids(
                    *v,
                    state,
                    target_schema,
                    source_schema,
                    case_sensitive,
                    bind_initial_paths,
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
                        bind_initial_paths,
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
                        bind_initial_paths,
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
                        bind_initial_paths,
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
                                bind_initial_paths,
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
                bind_initial_paths,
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
                bind_initial_paths,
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
                        bind_initial_paths,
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
            bind_initial_paths,
        ))),
        Expr::IsNotFalse(e) => Expr::IsNotFalse(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
            bind_initial_paths,
        ))),
        Expr::IsTrue(e) => Expr::IsTrue(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
            bind_initial_paths,
        ))),
        Expr::IsNotTrue(e) => Expr::IsNotTrue(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
            bind_initial_paths,
        ))),
        Expr::IsNull(e) => Expr::IsNull(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
            bind_initial_paths,
        ))),
        Expr::IsNotNull(e) => Expr::IsNotNull(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
            bind_initial_paths,
        ))),
        Expr::IsUnknown(e) => Expr::IsUnknown(Box::new(merge_disambiguate_unqualified_plan_ids(
            *e,
            state,
            target_schema,
            source_schema,
            case_sensitive,
            bind_initial_paths,
        ))),
        Expr::IsNotUnknown(e) => {
            Expr::IsNotUnknown(Box::new(merge_disambiguate_unqualified_plan_ids(
                *e,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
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
                bind_initial_paths,
            )),
            negated,
            low: Box::new(merge_disambiguate_unqualified_plan_ids(
                *low,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
            )),
            high: Box::new(merge_disambiguate_unqualified_plan_ids(
                *high,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
            )),
        },
        Expr::IsDistinctFrom { left, right } => Expr::IsDistinctFrom {
            left: Box::new(merge_disambiguate_unqualified_plan_ids(
                *left,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
            )),
            right: Box::new(merge_disambiguate_unqualified_plan_ids(
                *right,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
            )),
        },
        Expr::IsNotDistinctFrom { left, right } => Expr::IsNotDistinctFrom {
            left: Box::new(merge_disambiguate_unqualified_plan_ids(
                *left,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
            )),
            right: Box::new(merge_disambiguate_unqualified_plan_ids(
                *right,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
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
                bind_initial_paths,
            )),
            pattern: Box::new(merge_disambiguate_unqualified_plan_ids(
                *pattern,
                state,
                target_schema,
                source_schema,
                case_sensitive,
                bind_initial_paths,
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
                bind_initial_paths,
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
                bind_initial_paths,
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
                        bind_initial_paths,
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
                bind_initial_paths,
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
