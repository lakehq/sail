// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion::arrow::datatypes::Schema;
use datafusion_common::DFSchemaRef;
use datafusion_expr::{Expr, Extension, LogicalPlan, LogicalPlanBuilder};
use sail_cache::remote_checkpoint::RemoteCheckpointRegistry;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_logical_plan::join_hint::JoinHintNode;
use sail_logical_plan::remote_checkpoint::RemoteCheckpointRelationNode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

mod aggregate;
mod alias;
mod catalog_partition;
mod column_op;
mod cte;
mod dedup;
mod filter;
mod hint;
mod join;
mod lateral;
mod lateral_join;
mod limit;
mod metadata;
mod misc;
mod missing_input;
mod na;
mod pivoting;
mod project;
mod read;
mod recursion;
mod repartition;
mod sample;
mod set_op;
mod sort;
mod stat;
mod temp_view;
mod time_travel;
mod udf;
mod udtf;
mod values;
mod window;
mod with_relations;

pub(super) use cte::{CteInfo, CteKind};
pub(super) use metadata::{
    visit_expression_children_in_scope, visit_expression_in_scope,
    visit_expression_with_lambda_scope,
};
pub(super) use missing_input::{MissingInputBoundaries, MissingInputResolution};
pub(super) use temp_view::{CatalogTableOrigin, LakePathOrigin, TableOrigin};

impl PlanResolver<'_> {
    pub(super) async fn resolve_subquery_plan(
        &self,
        plan: spec::QueryPlan,
        outer_schema: DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut scope = state.enter_query_scope(outer_schema);
        let plan = self.resolve_query_plan(plan, scope.state()).await?;
        if self.config.pull_hints_into_subqueries {
            Ok(plan)
        } else {
            // Keep hints on joins inside the subquery.
            Ok(JoinHintNode::take_from_input(plan)?.0)
        }
    }

    /// Resolve query plan.
    /// No hidden fields are kept in the resolved plan.
    #[async_recursion]
    pub(super) async fn resolve_query_plan(
        &self,
        plan: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let plan = self
            .resolve_query_plan_with_hidden_fields(plan, state)
            .await?;
        let plan = if state.has_subqueries {
            JoinHintNode::lift_over_subqueries(plan)?
        } else {
            plan
        };
        let plan = self.remove_hidden_fields(plan, state, false)?;
        if state.has_metadata_distinct {
            self.resolve_distinct_metadata(plan, state)
        } else {
            Ok(plan)
        }
    }

    /// Resolve query plan.
    /// The resolved plan may contain hidden fields.
    /// If the hidden fields cannot be handled,
    /// [`Self::resolve_query_plan`] should be used instead.
    #[async_recursion]
    async fn resolve_query_plan_with_hidden_fields(
        &self,
        plan: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::QueryNode;

        let project_metadata = !state.metadata_references.is_empty();
        let mut identifiers = vec![];
        let mut references =
            self.metadata_references(&plan, &state.metadata_references, state, &mut identifiers);
        // Use the same parameter binding and folding as attribute resolution.
        // Invalid expressions are diagnosed in their normal resolution scope.
        for identifier in identifiers {
            let schema = Arc::new(datafusion_common::DFSchema::empty());
            if let Ok(name) = self
                .resolve_identifier_name(identifier, &schema, state)
                .await
            {
                references.push(name);
            }
        }
        let mut scope = metadata::MetadataScope::new(state, references);
        let state = scope.state();
        let plan_id = plan.plan_id;
        let plan = match plan.node {
            QueryNode::Read {
                read_type,
                is_streaming: _,
            } => self.resolve_query_read(read_type, state).await?,
            QueryNode::Project { input, expressions } => {
                self.resolve_query_project(
                    input.map(|x| *x),
                    expressions,
                    project_metadata,
                    plan_id.is_some(),
                    state,
                )
                .await?
            }
            QueryNode::Filter { input, condition } => {
                self.resolve_query_filter(*input, condition, state).await?
            }
            QueryNode::Join(join) => self.resolve_query_join(join, state).await?,
            QueryNode::SetOperation(op) => self.resolve_query_set_operation(op, state).await?,
            QueryNode::Sort {
                input,
                order,
                is_global,
            } => {
                self.resolve_query_sort(*input, order, is_global, state)
                    .await?
            }
            QueryNode::Limit { input, skip, limit } => {
                self.resolve_query_limit(*input, skip, limit, state).await?
            }
            QueryNode::Aggregate(aggregate) => {
                self.resolve_query_aggregate(aggregate, state).await?
            }
            QueryNode::WithParameters {
                input,
                positional_arguments,
                named_arguments,
            } => {
                self.resolve_query_with_parameters(
                    *input,
                    positional_arguments,
                    named_arguments,
                    state,
                )
                .await?
            }
            QueryNode::LocalRelation { data, schema } => {
                self.resolve_query_local_relation(data, schema, state)
                    .await?
            }
            QueryNode::Sample(sample) => self.resolve_query_sample(sample, state).await?,
            QueryNode::TableSample { input, sample } => {
                let plan = self.resolve_query_plan(*input, state).await?;
                self.apply_table_sample(plan, sample, state).await?
            }
            QueryNode::Deduplicate(deduplicate) => {
                self.resolve_query_deduplicate(deduplicate, plan_id.is_some(), state)
                    .await?
            }
            QueryNode::Range(range) => self.resolve_query_range(range, state).await?,
            QueryNode::SubqueryAlias {
                input,
                alias,
                qualifier,
            } => {
                self.resolve_query_subquery_alias(*input, alias, qualifier, state)
                    .await?
            }
            QueryNode::Repartition {
                input,
                num_partitions,
                shuffle,
            } => {
                self.resolve_query_repartition(*input, num_partitions, shuffle, state)
                    .await?
            }
            QueryNode::ToDf {
                input,
                column_names,
            } => {
                self.resolve_query_to_df(*input, column_names, state)
                    .await?
            }
            QueryNode::WithColumnsRenamed {
                input,
                rename_columns_map,
            } => {
                self.resolve_query_with_columns_renamed(*input, rename_columns_map, state)
                    .await?
            }
            QueryNode::Drop {
                input,
                columns,
                column_names,
            } => {
                self.resolve_query_drop(*input, columns, column_names, state)
                    .await?
            }
            QueryNode::Tail { input, limit } => {
                self.resolve_query_tail(*input, limit, state).await?
            }
            QueryNode::WithColumns { input, aliases } => {
                self.resolve_query_with_columns(*input, aliases, state)
                    .await?
            }
            QueryNode::Hint {
                input,
                name,
                parameters,
            } => {
                self.resolve_query_hint(*input, name, parameters, state)
                    .await?
            }
            QueryNode::Pivot(pivot) => self.resolve_query_pivot(pivot, state).await?,
            QueryNode::Unpivot(unpivot) => self.resolve_query_unpivot(unpivot, state).await?,
            QueryNode::ToSchema { input, schema } => {
                self.resolve_query_to_schema(*input, schema, state).await?
            }
            QueryNode::RepartitionByExpression {
                input,
                partition_expressions,
                num_partitions,
            } => {
                self.resolve_query_repartition_by_expression(
                    *input,
                    partition_expressions,
                    num_partitions,
                    state,
                )
                .await?
            }
            QueryNode::MapPartitions {
                input,
                function,
                is_barrier,
            } => {
                self.resolve_query_map_partitions(*input, function, is_barrier, state)
                    .await?
            }
            QueryNode::CollectMetrics {
                input,
                name,
                metrics,
            } => {
                self.resolve_query_collect_metrics(*input, name, metrics, state)
                    .await?
            }
            QueryNode::Parse(parse) => self.resolve_query_parse(parse, state).await?,
            QueryNode::GroupMap(map) => self.resolve_query_group_map(map, state).await?,
            QueryNode::CoGroupMap(map) => self.resolve_query_co_group_map(map, state).await?,
            QueryNode::WithWatermark(watermark) => {
                self.resolve_query_with_watermark(watermark, state).await?
            }
            QueryNode::ApplyInPandasWithState(apply) => {
                self.resolve_query_apply_in_pandas_with_state(apply, state)
                    .await?
            }
            QueryNode::CachedLocalRelation { .. } => {
                return Err(PlanError::todo("cached local relation"));
            }
            QueryNode::CachedRemoteRelation { relation_id } => {
                let registry = self.ctx.extension::<RemoteCheckpointRegistry>()?;
                let descriptor = registry.get(&relation_id)?.ok_or_else(|| {
                    PlanError::analysis(format!(
                        "remote checkpoint relation does not exist: {relation_id}"
                    ))
                })?;
                let names = state.register_fields(descriptor.logical_schema.fields());
                let fields = descriptor
                    .logical_schema
                    .fields()
                    .iter()
                    .zip(names)
                    .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
                    .collect::<Vec<_>>();
                let schema = Arc::new(Schema::new_with_metadata(
                    fields,
                    descriptor.logical_schema.metadata().clone(),
                ));
                LogicalPlan::Extension(Extension {
                    node: Arc::new(RemoteCheckpointRelationNode::try_new(relation_id, schema)?),
                })
            }
            QueryNode::CommonInlineUserDefinedTableFunction(udtf) => {
                self.resolve_query_common_inline_udtf(udtf, state).await?
            }
            QueryNode::FillNa {
                input,
                columns,
                values,
            } => {
                self.resolve_query_fill_na(*input, columns, values, state)
                    .await?
            }
            QueryNode::DropNa {
                input,
                columns,
                min_non_nulls,
            } => {
                self.resolve_query_drop_na(*input, columns, min_non_nulls, state)
                    .await?
            }
            QueryNode::Replace {
                input,
                columns,
                replacements,
            } => {
                self.resolve_query_replace(*input, columns, replacements, state)
                    .await?
            }
            QueryNode::StatSummary { input, statistics } => {
                self.resolve_query_stat_summary(*input, vec![], statistics, state)
                    .await?
            }
            QueryNode::StatCrosstab {
                input,
                left_column,
                right_column,
            } => {
                self.resolve_query_stat_cross_tab(*input, left_column, right_column, state)
                    .await?
            }
            QueryNode::StatDescribe { input, columns } => {
                self.resolve_query_stat_describe(*input, columns, state)
                    .await?
            }
            QueryNode::StatCov {
                input,
                left_column,
                right_column,
            } => {
                self.resolve_query_stat_cov(*input, left_column, right_column, state)
                    .await?
            }
            QueryNode::StatCorr {
                input,
                left_column,
                right_column,
                method,
            } => {
                self.resolve_query_stat_corr(*input, left_column, right_column, method, state)
                    .await?
            }
            QueryNode::StatApproxQuantile { .. } => {
                return Err(PlanError::todo("approx quantile"));
            }
            QueryNode::StatFreqItems { .. } => {
                return Err(PlanError::todo("freq items"));
            }
            QueryNode::StatSampleBy {
                input,
                column,
                fractions,
                seed,
            } => {
                self.resolve_query_stat_sample_by(*input, column, fractions, seed, state)
                    .await?
            }
            QueryNode::Empty { produce_one_row } => self.resolve_query_empty(produce_one_row)?,
            QueryNode::Values(values) => self.resolve_query_values(values, state).await?,
            QueryNode::TableAlias {
                input,
                name,
                columns,
            } => {
                self.resolve_query_table_alias(*input, name, columns, state)
                    .await?
            }
            QueryNode::WithCtes {
                input,
                recursive,
                ctes,
            } => {
                self.resolve_query_with_ctes(*input, recursive, ctes, state)
                    .await?
            }
            QueryNode::WithRelations { root, references } => {
                self.resolve_query_with_relations(*root, references, state)
                    .await?
            }
            QueryNode::LateralView {
                input,
                function,
                arguments,
                named_arguments,
                table_alias,
                column_aliases,
                outer,
            } => {
                self.resolve_query_lateral_view(
                    input.map(|x| *x),
                    function,
                    arguments,
                    named_arguments,
                    table_alias,
                    column_aliases,
                    outer,
                    state,
                )
                .await?
            }
            QueryNode::LateralJoin {
                left,
                right,
                join_condition,
                join_type,
            } => {
                self.resolve_query_lateral_join(*left, *right, join_condition, join_type, state)
                    .await?
            }
            QueryNode::NamedWindows { input, windows } => {
                self.resolve_named_windows(*input, windows, state).await?
            }
        };
        self.verify_query_plan(&plan, state)?;
        if !state.metadata_references.is_empty()
            && plan.schema().fields().iter().any(|field| {
                state
                    .get_field_info(field.name())
                    .is_ok_and(|info| info.projects_metadata())
            })
        {
            let fields = Self::bound_metadata_fields(&plan, state)?;
            state.bound_metadata.extend(
                fields
                    .into_iter()
                    .filter(|id| plan.schema().has_column_with_unqualified_name(id)),
            );
        }
        self.register_schema_with_plan_id(&plan, plan_id, state)?;
        Ok(plan)
    }

    fn remove_hidden_fields(
        &self,
        plan: LogicalPlan,
        state: &PlanResolverState,
        preserve_metadata: bool,
    ) -> PlanResult<LogicalPlan> {
        let mut columns = vec![];
        let mut has_hidden_columns = false;
        for column in plan.schema().columns() {
            let info = state.get_field_info(column.name())?;
            if info.is_hidden() && !(preserve_metadata && info.is_metadata()) {
                has_hidden_columns = true;
            } else {
                columns.push(column);
            }
        }
        if has_hidden_columns {
            let plan = LogicalPlanBuilder::new(plan)
                .project(columns.into_iter().map(Expr::Column))?
                .build()?;
            Ok(plan)
        } else {
            Ok(plan)
        }
    }

    /// All resolved plans must have "resolved columns".
    /// If you define new fields in the plan, register the field in the state and use the "resolved field name" to alias the newly created field.
    /// If you fetch an existing field in the plan, you likely have the "unresolved" field name from the spec.
    /// Convert the unresolved field name to the "resolved field name" using the state.
    fn verify_query_plan(&self, plan: &LogicalPlan, state: &PlanResolverState) -> PlanResult<()> {
        let invalid = plan
            .schema()
            .fields()
            .iter()
            .filter_map(|f| {
                if state.get_field_info(f.name()).is_ok() {
                    None
                } else {
                    Some(f.name().to_string())
                }
            })
            .collect::<Vec<_>>();
        if invalid.is_empty() {
            Ok(())
        } else {
            Err(PlanError::internal(format!(
                "a plan resolver bug has produced invalid fields: {invalid:?}",
            )))
        }
    }

    fn register_schema_with_plan_id(
        &self,
        plan: &LogicalPlan,
        plan_id: Option<i64>,
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        if let Some(plan_id) = plan_id {
            state.register_plan_schema(plan.schema(), plan_id)?;
        }
        Ok(())
    }
}
