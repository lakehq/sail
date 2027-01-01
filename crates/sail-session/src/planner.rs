// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::Session;
use datafusion::common::config::TableParquetOptions;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    LexOrdering, OrderingRequirements, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{
    DFSchema, DataFusionError, Statistics, internal_datafusion_err, internal_err, not_impl_err,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
use datafusion_datasource::source::{DataSource, DataSourceExec};
use datafusion_datasource::{PartitionedFile, TableSchema};
use datafusion_expr::{LogicalPlan, SortExpr, UserDefinedLogicalNode};
use datafusion_physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion_physical_expr::{Partitioning, RangePartitioning, create_physical_sort_exprs};
use sail_cache::remote_checkpoint::RemoteCheckpointRegistry;
use sail_catalog_system::planner::SystemTablePhysicalPlanner;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::logical_rewriter::LogicalRewriter;
use sail_common_datafusion::rename::physical_plan::rename_projected_physical_plan;
use sail_common_datafusion::scan::with_parquet_options;
use sail_common_datafusion::session::job::{AccessCleanupExec, AccessCleanupNode};
use sail_common_datafusion::session::shared_cte::{SharedCteConfig, SharedCteExecution};
use sail_common_datafusion::streaming::event::schema::{
    to_flow_event_field_names, to_flow_event_projection,
};
use sail_data_source::formats::console::ConsolePhysicalPlanner;
use sail_data_source::formats::noop::NoopPhysicalPlanner;
use sail_data_source::formats::python::PythonPhysicalPlanner;
use sail_data_source::listing::planner::ListingPhysicalPlanner;
use sail_delta_lake::logical::DeltaMetadataAggregateRewriter;
use sail_delta_lake::physical::DeltaPhysicalPlanner;
use sail_iceberg::IcebergPhysicalPlanner;
use sail_logical_optimizer::rewrite_nested_nullability_casts;
use sail_logical_plan::barrier::BarrierNode;
use sail_logical_plan::map_partitions::MapPartitionsNode;
use sail_logical_plan::monotonic_id::MonotonicIdNode;
use sail_logical_plan::range::RangeNode;
use sail_logical_plan::remote_checkpoint::{
    RemoteCheckpointCommandNode, RemoteCheckpointRelationNode,
};
use sail_logical_plan::repartition::{ExplicitRepartitionKind, ExplicitRepartitionNode};
use sail_logical_plan::schema_pivot::SchemaPivotNode;
use sail_logical_plan::seeded_random::SeededRandomNode;
use sail_logical_plan::show_string::ShowStringNode;
use sail_logical_plan::sort::{RequiredSortNode, SortWithinPartitionsNode};
use sail_logical_plan::spark_partition_id::SparkPartitionIdNode;
use sail_logical_plan::streaming::collector::StreamCollectorNode;
use sail_logical_plan::streaming::filter::StreamFilterNode;
use sail_logical_plan::streaming::limit::StreamLimitNode;
use sail_logical_plan::streaming::source_adapter::StreamSourceAdapterNode;
use sail_logical_plan::streaming::source_wrapper::StreamSourceWrapperNode;
use sail_logical_plan::tail::TailNode;
use sail_physical_optimizer::{SharedCteQueryPartitions, SharedCteRestrictions};
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_physical_plan::lake_procedure::LakeProcedureExec;
use sail_physical_plan::map_partitions::MapPartitionsExec;
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::range::RangeExec;
use sail_physical_plan::range_repartition::{RangeRepartitionExec, RangeSample};
use sail_physical_plan::range_sample::RangePartitionSampleExec;
use sail_physical_plan::remote_checkpoint::{
    CheckpointDataSource, RemoteCheckpointCommitExec, RemoteCheckpointWriteExec,
    checkpoint_storage_schema,
};
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::schema_pivot::SchemaPivotExec;
use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};
use sail_physical_plan::shared_cte::blocking::{ctes_read_without_holding, holds_output};
use sail_physical_plan::shared_cte::{
    SharedCteRestriction, ctes_read_again, shared_cte_restrictions,
};
use sail_physical_plan::show_string::ShowStringExec;
use sail_physical_plan::spark_partition_id::SparkPartitionIdExec;
use sail_physical_plan::streaming::collector::StreamCollectorExec;
use sail_physical_plan::streaming::filter::StreamFilterExec;
use sail_physical_plan::streaming::limit::StreamLimitExec;
use sail_physical_plan::streaming::source_adapter::StreamSourceAdapterExec;
use sail_physical_plan::tail::TailExec;
use sail_physical_plan::writer_input::has_query_partitions;
use sail_plan::catalog::CatalogCommandNode;
use sail_plan::procedure::LakeProcedureNode;
use sail_plan::shared_cte::SharedCteBody;

use crate::scalar_subquery::{
    ensure_scalar_subquery_nullability, share_equivalent_scalar_subqueries,
};
use crate::shared_cte::{SharedCtePlanner, shared_cte_bodies};

#[derive(Debug)]
pub struct ExtensionQueryPlanner {}

pub struct ExtensionPhysicalPlanner;

pub fn new_query_planner() -> Arc<dyn QueryPlanner + Send + Sync> {
    Arc::new(ExtensionQueryPlanner {})
}

#[async_trait]
impl QueryPlanner for ExtensionQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        // A shared CTE body is planned before the plans that refer to it.
        let mut shared_ctes = SharedCtePlanner::default();
        let mut bodies = vec![];
        for body in shared_cte_bodies(logical_plan)? {
            let (plan, query_partitions) = self
                .plan_shared_cte(body.plan(), session, &shared_ctes)
                .await?;
            shared_ctes.add(
                &body,
                body.name().to_string(),
                Arc::clone(&plan),
                query_partitions,
            )?;
            bodies.push((body, plan));
        }
        let plan = self.plan(logical_plan, session, &shared_ctes).await?;
        // The query is planned again when a reference is to evaluate its CTE itself.
        if !decline_shared_ctes(session, &plan, &bodies) {
            self.restrict_shared_ctes(session, &plan, &mut bodies, &mut shared_ctes)
                .await?;
        }
        shared_ctes.finish(plan)
    }
}

/// Lets each reference evaluate a shared CTE itself (see [`SharedCteBody::inline`]) where
/// that is better than one evaluation for the plan of the query and the plans of the
/// bodies, which are planned by now. A CTE that must be evaluated once remains shared.
/// Returns whether the references of a CTE are to evaluate it themselves.
fn decline_shared_ctes(
    session: &dyn Session,
    plan: &Arc<dyn ExecutionPlan>,
    bodies: &[(Arc<SharedCteBody>, Arc<dyn ExecutionPlan>)],
) -> bool {
    let runtime = session.runtime_env();
    let execution = session
        .extension::<SharedCteConfig>()
        .map(|config| config.execution())
        .unwrap_or_default();
    // Workers retain the rows independently of the driver's memory and spill limits.
    // When collecting metrics on a bounded driver, avoid buffering optional CTEs there.
    let limited = !matches!(execution, SharedCteExecution::Workers)
        && matches!(runtime.memory_pool.memory_limit(), MemoryLimit::Finite(_));
    let spills =
        matches!(execution, SharedCteExecution::Local) && runtime.disk_manager.tmp_files_enabled();
    let retains_within_limit = !limited || spills;
    // With a memory limit and temporary files, a nested loop join executes its build
    // side again to spill it, and a shared CTE that it reads keeps all its rows and
    // its evaluation for that.
    let plans = || std::iter::once(plan).chain(bodies.iter().map(|(_, plan)| plan));
    let read_again = if limited && spills {
        plans().flat_map(ctes_read_again).collect::<HashSet<_>>()
    } else {
        HashSet::new()
    };
    let streamed = plans()
        .flat_map(ctes_read_without_holding)
        .collect::<HashSet<_>>();
    let mut declined = false;
    for (id, (body, plan)) in bodies.iter().enumerate() {
        // A body that returns rows before its input ends would keep up to all its rows
        // for a reference that reads it late, while each reference that evaluates the
        // body itself keeps little, unless every reference holds all the rows that it
        // reads.
        let covered = holds_output(plan) || !streamed.contains(&id);
        let share =
            body.must_share() || (retains_within_limit && covered && !read_again.contains(&id));
        if !share {
            body.inline();
            declined = true;
        }
    }
    declined
}

impl ExtensionQueryPlanner {
    async fn plan_shared_cte(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
        shared_ctes: &SharedCtePlanner,
    ) -> datafusion::common::Result<(Arc<dyn ExecutionPlan>, bool)> {
        let Some(state) = session.as_any().downcast_ref::<SessionState>() else {
            let plan = self.plan(logical_plan, session, shared_ctes).await?;
            let query_partitions = has_query_partitions(&plan);
            return Ok((plan, query_partitions));
        };
        let probe = SharedCteQueryPartitions::new();
        let mut state = state.clone();
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(probe.clone());
        let plan = self.plan(logical_plan, &state, shared_ctes).await?;
        let query_partitions = probe.get().unwrap_or_else(|| has_query_partitions(&plan));
        Ok((plan, query_partitions))
    }

    /// Plans again each shared CTE whose references all read only the rows of the keys
    /// of filtered join inputs (see [`SharedCteRestriction`]), so that it computes only
    /// the rows of the keys of all its references. The plan of a CTE remains as it is
    /// when the optimizer adds no such restriction to it, and when the CTE must be
    /// evaluated once.
    async fn restrict_shared_ctes(
        &self,
        session: &dyn Session,
        plan: &Arc<dyn ExecutionPlan>,
        bodies: &mut [(Arc<SharedCteBody>, Arc<dyn ExecutionPlan>)],
        shared_ctes: &mut SharedCtePlanner,
    ) -> datafusion::common::Result<()> {
        let mut restrictions =
            shared_cte_restrictions(std::iter::once(plan).chain(bodies.iter().map(|(_, x)| x)));
        for (id, (body, plan)) in bodies.iter_mut().enumerate() {
            let Some(references) = restrictions.remove(&id) else {
                continue;
            };
            if body.must_share() {
                continue;
            }
            if let Some(restricted) = self
                .plan_restricted(body, references, session, shared_ctes)
                .await?
            {
                shared_ctes.replace(id, Arc::clone(&restricted));
                *plan = restricted;
            }
        }
        Ok(())
    }

    /// Plans the shared CTE with the restrictions of its references in the configuration
    /// options, for the join reorder rule to restrict it to the keys of all the
    /// references. Returns the plan if the rule restricted it.
    async fn plan_restricted(
        &self,
        body: &SharedCteBody,
        references: Vec<Vec<SharedCteRestriction>>,
        session: &dyn Session,
        shared_ctes: &SharedCtePlanner,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(state) = session.as_any().downcast_ref::<SessionState>() else {
            return Ok(None);
        };
        let restrictions = SharedCteRestrictions::new(references);
        let mut state = state.clone();
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(restrictions.clone());
        let plan = self.plan(body.plan(), &state, shared_ctes).await?;
        Ok(restrictions.applied().then_some(plan))
    }

    async fn plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
        shared_ctes: &SharedCtePlanner,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        // TODO: show rewriters and the final logical plan in `EXPLAIN`.
        let rewriters: Vec<Box<dyn LogicalRewriter>> = vec![
            Box::new(DeltaMetadataAggregateRewriter),
            Box::new(sail_iceberg::logical::IcebergMetadataAggregateRewriter),
        ];
        // Equivalent scalar subqueries are shared before the rewriters, which give each
        // rewritten scan its own source. The rewritten bodies remain equal, so DataFusion
        // still executes them once.
        let mut logical_plan = share_equivalent_scalar_subqueries(logical_plan.clone())?;
        if !session.physical_optimizers().is_empty() {
            for rewriter in rewriters {
                logical_plan = rewriter.rewrite(logical_plan, session).await?.data;
            }
        }
        logical_plan = sail_plan::function::prepare_async_functions(logical_plan)?;
        logical_plan = rewrite_nested_nullability_casts(logical_plan)?;
        if session.physical_optimizers().is_empty() {
            logical_plan = logical_plan
                .transform_up(|plan| match plan {
                    LogicalPlan::Distinct(datafusion_expr::Distinct::All(input)) => {
                        let group_expr: Vec<datafusion_expr::Expr> = input
                            .schema()
                            .columns()
                            .into_iter()
                            .map(datafusion_expr::Expr::Column)
                            .collect();
                        let agg = datafusion_expr::Aggregate::try_new(input, group_expr, vec![])?;
                        Ok(Transformed::yes(LogicalPlan::Aggregate(agg)))
                    }
                    other => Ok(Transformed::no(other)),
                })?
                .data;
        }
        let extension_planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>> = vec![
            Arc::new(DeltaPhysicalPlanner),
            Arc::new(IcebergPhysicalPlanner),
            Arc::new(SystemTablePhysicalPlanner),
            Arc::new(ListingPhysicalPlanner::default()),
            Arc::new(ConsolePhysicalPlanner),
            Arc::new(NoopPhysicalPlanner),
            Arc::new(PythonPhysicalPlanner),
            Arc::new(ExtensionPhysicalPlanner),
            Arc::new(shared_ctes.clone()),
        ];
        let extension_planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>> =
            if session.physical_optimizers().is_empty() {
                extension_planners
                    .into_iter()
                    .map(|inner| {
                        Arc::new(FinalizingExtensionPlanner { inner })
                            as Arc<dyn ExtensionPlanner + Send + Sync>
                    })
                    .collect()
            } else {
                extension_planners
            };
        let planner = DefaultPhysicalPlanner::with_extension_planners(extension_planners);
        let plan = if session.physical_optimizers().is_empty() {
            let prepared = prepare_provider_logical_plan_for_direct_execution(logical_plan)?;
            let raw = planner.create_physical_plan(&prepared, session).await?;
            sail_plan_backend::finalize::finalize_provider_execution_plan(
                raw,
                session.config_options(),
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        } else {
            planner.create_physical_plan(&logical_plan, session).await?
        };
        ensure_scalar_subquery_nullability(plan)
    }
}

/// Prepares provider-constructed logical plans for direct execution without DataFusion logical or
/// physical optimizer rules:
/// 1. Decorrelates `InSubquery`, `Exists`, and `ScalarSubquery` expressions inside `Filter` and
///    `Projection` nodes into joins.
/// 2. Inserts explicit single-partitioning and sorting below `LogicalPlan::Window` nodes so
///    `DefaultPhysicalPlanner`'s built-in sanity check sees satisfied window orderings.
fn prepare_provider_logical_plan_for_direct_execution(
    plan: LogicalPlan,
) -> datafusion::common::Result<LogicalPlan> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion_expr::logical_plan::{Partitioning as LogicalPartitioning, Repartition, Sort};
    use datafusion_expr::{Expr, SortExpr};

    let mut subq_counter = 0usize;
    let plan = decorrelate_provider_subqueries(plan, &mut subq_counter)?;

    plan.transform_up(|node| match node {
        LogicalPlan::Window(mut window) => {
            let mut sort_exprs: Vec<SortExpr> = Vec::new();
            if let Some(Expr::WindowFunction(wf)) = window.window_expr.first() {
                for expr in &wf.params.partition_by {
                    sort_exprs.push(SortExpr::new(expr.clone(), true, false));
                }
                for ord in &wf.params.order_by {
                    sort_exprs.push(ord.clone());
                }
            }
            let single = Arc::new(LogicalPlan::Repartition(Repartition {
                input: Arc::clone(&window.input),
                partitioning_scheme: LogicalPartitioning::RoundRobinBatch(1),
            }));
            window.input = if sort_exprs.is_empty() {
                single
            } else {
                Arc::new(LogicalPlan::Sort(Sort {
                    expr: sort_exprs,
                    input: single,
                    fetch: None,
                }))
            };
            Ok(Transformed::yes(LogicalPlan::Window(window)))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|t| t.data)
}

fn expr_has_provider_subquery(expr: &datafusion_expr::Expr) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::Expr;

    let mut found = false;
    let _ = expr.apply(|e| {
        if matches!(
            e,
            Expr::InSubquery(_) | Expr::Exists(_) | Expr::ScalarSubquery(_)
        ) {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });
    found
}

fn resolve_provider_outer_column(
    schema: &DFSchema,
    col: &datafusion_common::Column,
) -> datafusion_common::Column {
    if schema.has_column(col) {
        return col.clone();
    }
    for (qual, field) in schema.iter() {
        if field.name() == &col.name {
            return datafusion_common::Column::new(qual.cloned(), field.name().clone());
        }
    }
    for (qual, field) in schema.iter() {
        if field.name().eq_ignore_ascii_case(&col.name) {
            return datafusion_common::Column::new(qual.cloned(), field.name().clone());
        }
    }
    col.clone()
}

fn split_conjuncts_df(expr: datafusion_expr::Expr, out: &mut Vec<datafusion_expr::Expr>) {
    use datafusion_expr::{BinaryExpr, Expr, Operator};

    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            split_conjuncts_df(*left, out);
            split_conjuncts_df(*right, out);
        }
        other => out.push(other),
    }
}

fn expr_has_outer_ref(expr: &datafusion_expr::Expr) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::Expr;

    let mut found = false;
    let _ = expr.apply(|e| {
        if matches!(e, Expr::OuterReferenceColumn(_, _)) {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });
    found
}

fn strip_outer_filters_for_exists(
    plan: LogicalPlan,
    drop_top_projection: bool,
) -> datafusion::common::Result<(LogicalPlan, Vec<datafusion_expr::Expr>)> {
    use datafusion_expr::LogicalPlanBuilder;

    match plan {
        LogicalPlan::SubqueryAlias(alias) => {
            let (inner, preds) =
                strip_outer_filters_for_exists(alias.input.as_ref().clone(), drop_top_projection)?;
            let rebuilt = LogicalPlanBuilder::from(inner)
                .alias(alias.alias)?
                .build()?;
            Ok((rebuilt, preds))
        }
        LogicalPlan::Projection(proj) if drop_top_projection => {
            // EXISTS only checks row presence, so drop top-level projection when pulling outer
            // filters from beneath it.
            strip_outer_filters_for_exists(proj.input.as_ref().clone(), true)
        }
        LogicalPlan::Filter(filter) => {
            let mut conjuncts = Vec::new();
            split_conjuncts_df(filter.predicate, &mut conjuncts);
            let mut outer_preds = Vec::new();
            let mut inner_preds = Vec::new();
            for c in conjuncts {
                if expr_has_outer_ref(&c) {
                    outer_preds.push(c);
                } else {
                    inner_preds.push(c);
                }
            }
            let (mut inner, mut below_outer) =
                strip_outer_filters_for_exists(filter.input.as_ref().clone(), false)?;
            if let Some(combined_inner) = inner_preds.into_iter().reduce(datafusion_expr::Expr::and)
            {
                inner = LogicalPlanBuilder::from(inner)
                    .filter(combined_inner)?
                    .build()?;
            }
            below_outer.extend(outer_preds);
            Ok((inner, below_outer))
        }
        other => Ok((other, Vec::new())),
    }
}

fn rewrite_outer_and_qualify_inner(
    expr: datafusion_expr::Expr,
    outer_schema: &DFSchema,
    lhs_alias: &str,
    rhs_alias: &str,
) -> datafusion::common::Result<datafusion_expr::Expr> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion_common::Column as DfColumn;
    use datafusion_expr::Expr;

    expr.transform_up(|e| match e {
        Expr::OuterReferenceColumn(_, col) => {
            let resolved = resolve_provider_outer_column(outer_schema, &col);
            Ok(Transformed::yes(Expr::Column(DfColumn::new(
                Some(lhs_alias.to_string()),
                resolved.name,
            ))))
        }
        Expr::Column(col) => Ok(Transformed::yes(Expr::Column(DfColumn::new(
            Some(rhs_alias.to_string()),
            col.name,
        )))),
        other => Ok(Transformed::no(other)),
    })
    .map(|t| t.data)
}

fn extract_corr_equi_pair(
    pred: &datafusion_expr::Expr,
) -> Option<(datafusion_expr::Expr, datafusion_common::Column)> {
    use datafusion_expr::{BinaryExpr, Expr, Operator};

    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = pred
    else {
        return None;
    };
    match (left.as_ref(), right.as_ref()) {
        (inner, Expr::OuterReferenceColumn(_, outer_col)) if !expr_has_outer_ref(inner) => {
            Some((inner.clone(), outer_col.clone()))
        }
        (Expr::OuterReferenceColumn(_, outer_col), inner) if !expr_has_outer_ref(inner) => {
            Some((inner.clone(), outer_col.clone()))
        }
        _ => None,
    }
}

type DecorrelatedScalarPlan = (LogicalPlan, Vec<(String, datafusion_common::Column)>);

fn decorrelate_correlated_scalar_plan(
    plan: LogicalPlan,
) -> datafusion::common::Result<Option<DecorrelatedScalarPlan>> {
    use datafusion_expr::{Expr, LogicalPlanBuilder};

    match plan {
        LogicalPlan::SubqueryAlias(alias) => {
            let Some((inner, corr)) =
                decorrelate_correlated_scalar_plan(alias.input.as_ref().clone())?
            else {
                return Ok(None);
            };
            let rebuilt = LogicalPlanBuilder::from(inner)
                .alias(alias.alias)?
                .build()?;
            Ok(Some((rebuilt, corr)))
        }
        LogicalPlan::Projection(proj) => {
            let Some((inner, corr)) =
                decorrelate_correlated_scalar_plan(proj.input.as_ref().clone())?
            else {
                return Ok(None);
            };
            let mut exprs = proj.expr;
            for (corr_name, _) in &corr {
                exprs.push(datafusion_expr::col(corr_name.as_str()));
            }
            let rebuilt = LogicalPlanBuilder::from(inner).project(exprs)?.build()?;
            Ok(Some((rebuilt, corr)))
        }
        LogicalPlan::Aggregate(agg) => {
            let (stripped_input, outer_preds) =
                strip_outer_filters_for_exists(agg.input.as_ref().clone(), false)?;
            if outer_preds.is_empty() {
                return Ok(None);
            }
            let mut group_exprs = agg.group_expr;
            let mut corr_keys = Vec::new();
            for (idx, pred) in outer_preds.iter().enumerate() {
                let Some((inner_expr, outer_col)) = extract_corr_equi_pair(pred) else {
                    return Ok(None);
                };
                let corr_name = format!("__corr_key_{idx}");
                group_exprs.push(inner_expr.alias(corr_name.clone()));
                corr_keys.push((corr_name, outer_col));
            }
            let orig_agg_names: Vec<String> = agg
                .schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let rebuilt_agg = LogicalPlanBuilder::from(stripped_input)
                .aggregate(group_exprs, agg.aggr_expr)?
                .build()?;
            // Preserve the original scalar output column first followed by the correlation keys.
            let mut out_exprs: Vec<Expr> = Vec::with_capacity(1 + corr_keys.len());
            let scalar_col = rebuilt_agg
                .schema()
                .fields()
                .iter()
                .position(|f| orig_agg_names.first().is_some_and(|n| n == f.name()))
                .unwrap_or(rebuilt_agg.schema().fields().len() - 1);
            let scalar_field = rebuilt_agg.schema().field(scalar_col);
            out_exprs.push(Expr::Column(datafusion_common::Column::from_name(
                scalar_field.name().clone(),
            )));
            for (corr_name, _) in &corr_keys {
                out_exprs.push(Expr::Column(datafusion_common::Column::from_name(
                    corr_name.clone(),
                )));
            }
            let projected = LogicalPlanBuilder::from(rebuilt_agg)
                .project(out_exprs)?
                .build()?;
            Ok(Some((projected, corr_keys)))
        }
        _ => Ok(None),
    }
}

fn rewrite_provider_subquery_expr(
    expr: datafusion_expr::Expr,
    input: &mut LogicalPlan,
    counter: &mut usize,
) -> datafusion::common::Result<datafusion_expr::Expr> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::functions_aggregate::expr_fn::count;
    use datafusion_common::{Column as DfColumn, ScalarValue};
    use datafusion_expr::{Expr, JoinType, LogicalPlanBuilder, lit, when};

    expr.transform_up(|node| match node {
        Expr::InSubquery(in_subq) => {
            let id = *counter;
            *counter += 1;
            let rhs_alias = format!("__subq_in_{id}");
            let stats_alias = format!("__subq_in_stats_{id}");
            let subq = decorrelate_provider_subqueries(
                in_subq.subquery.subquery.as_ref().clone(),
                counter,
            )?;
            let first_col = subq
                .schema()
                .columns()
                .into_iter()
                .next()
                .ok_or_else(|| internal_datafusion_err!("IN subquery has empty schema"))?;
            let subq_proj = LogicalPlanBuilder::from(subq)
                .project(vec![Expr::Column(first_col).alias("__in_val")])?
                .build()?;
            let stats_plan = LogicalPlanBuilder::from(subq_proj.clone())
                .aggregate(
                    Vec::<Expr>::new(),
                    vec![
                        count(lit(1i64)).alias("__cnt"),
                        count(Expr::Column(DfColumn::from_name("__in_val"))).alias("__nn_cnt"),
                    ],
                )?
                .alias(stats_alias.clone())?
                .build()?;
            let rhs_aliased = LogicalPlanBuilder::from(subq_proj)
                .alias(rhs_alias.clone())?
                .build()?;
            let lhs = (*in_subq.expr).clone();
            let rhs_col = Expr::Column(DfColumn::new(Some(rhs_alias.clone()), "__in_val"));
            let left_plan = std::mem::replace(
                input,
                LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(DFSchema::empty()),
                }),
            );
            let joined = LogicalPlanBuilder::from(left_plan)
                .join_on(
                    rhs_aliased,
                    JoinType::LeftMark,
                    vec![lhs.clone().eq(rhs_col)],
                )?
                .cross_join(stats_plan)?
                .build()?;
            *input = joined;

            let cnt_col = Expr::Column(DfColumn::new(Some(stats_alias.clone()), "__cnt"));
            let nn_cnt_col = Expr::Column(DfColumn::new(Some(stats_alias), "__nn_cnt"));
            let mark_col = Expr::Column(DfColumn::new(Some(rhs_alias), "mark"));
            let in_result = when(cnt_col.clone().eq(lit(0i64)), lit(false))
                .when(mark_col, lit(true))
                .when(
                    lhs.is_null().or(nn_cnt_col.lt(cnt_col)),
                    lit(ScalarValue::Boolean(None)),
                )
                .otherwise(lit(false))?;
            let final_expr = if in_subq.negated {
                Expr::Not(Box::new(in_result))
            } else {
                in_result
            };
            Ok(Transformed::yes(final_expr))
        }
        Expr::Exists(exists) => {
            let id = *counter;
            *counter += 1;
            let rhs_alias = format!("__subq_exists_{id}");
            let subq = decorrelate_provider_subqueries(
                exists.subquery.subquery.as_ref().clone(),
                counter,
            )?;
            let (stripped, outer_preds) = strip_outer_filters_for_exists(subq, true)?;
            let left_plan = std::mem::replace(
                input,
                LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(DFSchema::empty()),
                }),
            );
            let exists_expr = if !outer_preds.is_empty() {
                let outer_schema = left_plan.schema().clone();
                let lhs_alias = format!("__subq_lhs_{id}");
                let left_aliased = LogicalPlanBuilder::from(left_plan)
                    .alias(lhs_alias.clone())?
                    .build()?;
                let rhs_aliased = LogicalPlanBuilder::from(stripped)
                    .alias(rhs_alias.clone())?
                    .build()?;
                let mut join_preds = Vec::with_capacity(outer_preds.len());
                for pred in outer_preds {
                    join_preds.push(rewrite_outer_and_qualify_inner(
                        pred,
                        outer_schema.as_ref(),
                        &lhs_alias,
                        &rhs_alias,
                    )?);
                }
                let joined = LogicalPlanBuilder::from(left_aliased)
                    .join_on(rhs_aliased, JoinType::LeftMark, join_preds)?
                    .build()?;
                let mut restored_proj: Vec<Expr> = outer_schema
                    .iter()
                    .map(|(qual, field)| {
                        Expr::Column(DfColumn::new(Some(lhs_alias.clone()), field.name().clone()))
                            .alias_qualified(qual.cloned(), field.name().clone())
                    })
                    .collect();
                restored_proj.push(Expr::Column(DfColumn::new(Some(rhs_alias.clone()), "mark")));
                *input = LogicalPlanBuilder::from(joined)
                    .project(restored_proj)?
                    .build()?;
                let mark = Expr::Column(DfColumn::new(Some(rhs_alias), "mark"));
                when(mark.clone().is_not_null(), mark).otherwise(lit(false))?
            } else {
                let stats_plan = LogicalPlanBuilder::from(stripped)
                    .aggregate(
                        Vec::<Expr>::new(),
                        vec![count(lit(1i64)).gt(lit(0i64)).alias("__exists")],
                    )?
                    .alias(rhs_alias.clone())?
                    .build()?;
                *input = LogicalPlanBuilder::from(left_plan)
                    .cross_join(stats_plan)?
                    .build()?;
                Expr::Column(DfColumn::new(Some(rhs_alias), "__exists"))
            };
            let final_expr = if exists.negated {
                Expr::Not(Box::new(exists_expr))
            } else {
                exists_expr
            };
            Ok(Transformed::yes(final_expr))
        }
        Expr::ScalarSubquery(subq) => {
            let id = *counter;
            *counter += 1;
            let rhs_alias = format!("__subq_scalar_{id}");
            let subq_plan =
                decorrelate_provider_subqueries(subq.subquery.as_ref().clone(), counter)?;
            let left_plan = std::mem::replace(
                input,
                LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(DFSchema::empty()),
                }),
            );
            let outer_schema = left_plan.schema().clone();
            if let Some((grouped, corr_keys)) =
                decorrelate_correlated_scalar_plan(subq_plan.clone())?
            {
                let scalar_col_name = grouped.schema().field(0).name().clone();
                let rhs_aliased = LogicalPlanBuilder::from(grouped)
                    .alias(rhs_alias.clone())?
                    .build()?;
                let mut on_exprs = Vec::with_capacity(corr_keys.len());
                for (corr_name, outer_col) in corr_keys {
                    let resolved_outer =
                        resolve_provider_outer_column(outer_schema.as_ref(), &outer_col);
                    on_exprs.push(Expr::Column(resolved_outer).eq(Expr::Column(DfColumn::new(
                        Some(rhs_alias.clone()),
                        corr_name,
                    ))));
                }
                *input = LogicalPlanBuilder::from(left_plan)
                    .join_on(rhs_aliased, JoinType::Left, on_exprs)?
                    .build()?;
                Ok(Transformed::yes(Expr::Column(DfColumn::new(
                    Some(rhs_alias),
                    scalar_col_name,
                ))))
            } else {
                let scalar_col_name = subq_plan.schema().field(0).name().clone();
                let rhs_aliased = LogicalPlanBuilder::from(subq_plan)
                    .alias(rhs_alias.clone())?
                    .build()?;
                *input = LogicalPlanBuilder::from(left_plan)
                    .join_on(rhs_aliased, JoinType::Left, vec![lit(true)])?
                    .build()?;
                Ok(Transformed::yes(Expr::Column(DfColumn::new(
                    Some(rhs_alias),
                    scalar_col_name,
                ))))
            }
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|t| t.data)
}

fn decorrelate_provider_subqueries(
    plan: LogicalPlan,
    counter: &mut usize,
) -> datafusion::common::Result<LogicalPlan> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion_expr::{Expr, LogicalPlanBuilder};

    plan.transform_up(|node| match node {
        LogicalPlan::Filter(filter) => {
            if !expr_has_provider_subquery(&filter.predicate) {
                return Ok(Transformed::no(LogicalPlan::Filter(filter)));
            }
            let orig_cols: Vec<Expr> = filter
                .input
                .schema()
                .columns()
                .into_iter()
                .map(Expr::Column)
                .collect();
            let mut extended_input = filter.input.as_ref().clone();
            let new_pred =
                rewrite_provider_subquery_expr(filter.predicate, &mut extended_input, counter)?;
            let rebuilt = LogicalPlanBuilder::from(extended_input)
                .filter(new_pred)?
                .project(orig_cols)?
                .build()?;
            Ok(Transformed::yes(rebuilt))
        }
        LogicalPlan::Projection(proj) => {
            if !proj.expr.iter().any(expr_has_provider_subquery) {
                return Ok(Transformed::no(LogicalPlan::Projection(proj)));
            }
            let orig_fields: Vec<(Option<datafusion_common::TableReference>, String)> = proj
                .schema
                .iter()
                .map(|(q, f)| (q.cloned(), f.name().clone()))
                .collect();
            let mut extended_input = proj.input.as_ref().clone();
            let mut new_exprs = Vec::with_capacity(proj.expr.len());
            for (expr, (qual, name)) in proj.expr.into_iter().zip(orig_fields) {
                let rewritten = rewrite_provider_subquery_expr(expr, &mut extended_input, counter)?;
                new_exprs.push(rewritten.alias_qualified(qual, name));
            }
            let rebuilt = LogicalPlanBuilder::from(extended_input)
                .project(new_exprs)?
                .build()?;
            Ok(Transformed::yes(rebuilt))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|t| t.data)
}

struct FinalizingExtensionPlanner {
    inner: Arc<dyn ExtensionPlanner + Send + Sync>,
}

#[async_trait]
impl ExtensionPlanner for FinalizingExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(plan) = self
            .inner
            .plan_extension(
                planner,
                node,
                logical_inputs,
                physical_inputs,
                session_state,
                planning_ctx,
            )
            .await?
        else {
            return Ok(None);
        };
        let finalized = sail_plan_backend::finalize::finalize_provider_execution_plan(
            plan,
            session_state.config_options(),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(Some(finalized))
    }

    async fn plan_table_scan(
        &self,
        planner: &dyn PhysicalPlanner,
        scan: &datafusion_expr::TableScan,
        session_state: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(plan) = self
            .inner
            .plan_table_scan(planner, scan, session_state, planning_ctx)
            .await?
        else {
            return Ok(None);
        };
        let finalized = sail_plan_backend::finalize::finalize_provider_execution_plan(
            plan,
            session_state.config_options(),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(Some(finalized))
    }
}

#[async_trait]
impl ExtensionPlanner for ExtensionPhysicalPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
        let plan: Arc<dyn ExecutionPlan> = if let Some(node) =
            node.as_any().downcast_ref::<RemoteCheckpointCommandNode>()
        {
            let [_logical_input] = logical_inputs else {
                return internal_err!("RemoteCheckpointCommand requires exactly one logical input");
            };
            let [input] = physical_inputs else {
                return internal_err!(
                    "RemoteCheckpointCommand requires exactly one physical input"
                );
            };
            let registry = session.extension::<RemoteCheckpointRegistry>()?;
            let (object_store_url, prefix) =
                registry.resolve_relation(session.runtime_env().as_ref(), node.relation_id())?;
            let storage_schema = checkpoint_storage_schema(node.logical_schema());
            let output_partitioning =
                checkpoint_schema_partitioning(input.output_partitioning(), &storage_schema)?;
            let output_ordering = input
                .output_ordering()
                .map(|ordering| checkpoint_schema_ordering(ordering, &storage_schema))
                .transpose()?;
            let writer: Arc<dyn ExecutionPlan> = Arc::new(RemoteCheckpointWriteExec::try_new(
                Arc::clone(input),
                object_store_url.clone(),
                prefix.clone(),
                Arc::clone(&storage_schema),
                input.output_ordering().cloned(),
            )?);
            Arc::new(RemoteCheckpointCommitExec::new(
                writer,
                node.relation_id().to_string(),
                object_store_url,
                prefix,
                Arc::clone(node.logical_schema()),
                storage_schema,
                output_partitioning,
                output_ordering,
            ))
        } else if let Some(node) = node.as_any().downcast_ref::<RemoteCheckpointRelationNode>() {
            let registry = session.extension::<RemoteCheckpointRegistry>()?;
            let descriptor = registry.get(node.relation_id())?.ok_or_else(|| {
                datafusion_common::DataFusionError::Plan(format!(
                    "checkpoint relation is not available: {}",
                    node.relation_id()
                ))
            })?;
            let logical_schema = UserDefinedLogicalNode::schema(node).inner().clone();
            let schema_matches = descriptor.storage_schema.fields().len()
                == logical_schema.fields().len()
                && descriptor
                    .storage_schema
                    .fields()
                    .iter()
                    .zip(logical_schema.fields())
                    .all(|(storage, logical)| storage.data_type() == logical.data_type());
            if !schema_matches {
                return internal_err!(
                    "checkpoint storage schema does not match the relation schema by position"
                );
            }
            let output_partitioning = checkpoint_schema_partitioning(
                &descriptor.output_partitioning,
                logical_schema.as_ref(),
            )?;
            let storage_output_ordering = descriptor
                .output_ordering
                .as_ref()
                .map(|ordering| {
                    checkpoint_schema_ordering(ordering, descriptor.storage_schema.as_ref())
                })
                .transpose()?;
            let scan: Arc<dyn ExecutionPlan> = if descriptor.storage_schema.fields().is_empty() {
                let partitions = descriptor
                    .partitions
                    .iter()
                    .map(|partition| {
                        let row_count = usize::try_from(partition.row_count).map_err(|_| {
                            datafusion_common::DataFusionError::Plan(
                                "checkpoint row count is too large".to_string(),
                            )
                        })?;
                        let batch = RecordBatch::try_new_with_options(
                            Arc::clone(&descriptor.storage_schema),
                            vec![],
                            &RecordBatchOptions::new().with_row_count(Some(row_count)),
                        )?;
                        Ok(vec![batch])
                    })
                    .collect::<datafusion_common::Result<Vec<_>>>()?;
                let source = MemorySourceConfig::try_new(
                    &partitions,
                    Arc::clone(&descriptor.storage_schema),
                    None,
                )?
                .try_with_sort_information(storage_output_ordering.clone().into_iter().collect())?;
                Arc::new(DataSourceExec::new(Arc::new(CheckpointDataSource::new(
                    Arc::new(source),
                    output_partitioning,
                ))))
            } else {
                let parquet_options = TableParquetOptions {
                    global: session.config_options().execution.parquet.clone(),
                    ..Default::default()
                };
                let source = with_parquet_options(
                    ParquetSource::new(TableSchema::from(Arc::clone(&descriptor.storage_schema))),
                    parquet_options,
                );
                let file_groups = descriptor
                    .partitions
                    .iter()
                    .map(|partition| {
                        let files = partition
                            .file
                            .as_ref()
                            .map(|file| {
                                let mut statistics =
                                    Statistics::new_unknown(descriptor.storage_schema.as_ref());
                                statistics.num_rows = Precision::Exact(
                                    usize::try_from(partition.row_count).map_err(|_| {
                                        datafusion_common::DataFusionError::Plan(
                                            "checkpoint row count is too large".to_string(),
                                        )
                                    })?,
                                );
                                Ok(PartitionedFile::new(file.location.to_string(), file.size)
                                    .with_statistics(Arc::new(statistics)))
                            })
                            .into_iter()
                            .collect::<datafusion_common::Result<Vec<_>>>()?;
                        Ok(FileGroup::new(files))
                    })
                    .collect::<datafusion_common::Result<Vec<_>>>()?;
                let total_rows =
                    descriptor
                        .partitions
                        .iter()
                        .try_fold(0_u64, |total, partition| {
                            total.checked_add(partition.row_count).ok_or_else(|| {
                                datafusion_common::DataFusionError::Plan(
                                    "checkpoint row count overflow".to_string(),
                                )
                            })
                        })?;
                let mut statistics = Statistics::new_unknown(descriptor.storage_schema.as_ref());
                statistics.num_rows =
                    Precision::Exact(usize::try_from(total_rows).map_err(|_| {
                        datafusion_common::DataFusionError::Plan(
                            "checkpoint row count is too large".to_string(),
                        )
                    })?);
                let scan = FileScanConfigBuilder::new(
                    descriptor.object_store_url.clone(),
                    Arc::new(source),
                )
                .with_file_groups(file_groups)
                .with_statistics(statistics)
                .with_output_ordering(storage_output_ordering.into_iter().collect())
                .with_preserve_order(true)
                .build();
                let projection = descriptor
                    .storage_schema
                    .fields()
                    .iter()
                    .zip(logical_schema.fields())
                    .enumerate()
                    .map(|(index, (storage, logical))| {
                        ProjectionExpr::new(
                            Arc::new(Column::new(storage.name(), index)) as Arc<dyn PhysicalExpr>,
                            logical.name(),
                        )
                    })
                    .collect::<ProjectionExprs>();
                let source = scan
                    .try_swapping_with_projection(&projection)?
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "checkpoint Parquet source rejected its column projection"
                        )
                    })?;
                Arc::new(DataSourceExec::new(Arc::new(CheckpointDataSource::new(
                    source,
                    output_partitioning,
                ))))
            };
            scan
        } else if let Some(node) = node.as_any().downcast_ref::<RangeNode>() {
            let schema = UserDefinedLogicalNode::schema(node).inner().clone();
            let projection = (0..schema.fields().len()).collect();
            Arc::new(RangeExec::try_new(
                node.range().clone(),
                node.num_partitions(),
                schema,
                projection,
            )?)
        } else if let Some(node) = node.as_any().downcast_ref::<ShowStringNode>() {
            let [input] = physical_inputs else {
                return internal_err!("ShowStringExec requires exactly one physical input");
            };
            Arc::new(ShowStringExec::new(
                input.clone(),
                node.names().to_vec(),
                node.limit(),
                node.format().clone(),
                UserDefinedLogicalNode::schema(node).inner().clone(),
            ))
        } else if let Some(node) = node.as_any().downcast_ref::<MapPartitionsNode>() {
            let [input] = physical_inputs else {
                return internal_err!("MapPartitionsExec requires exactly one physical input");
            };
            Arc::new(MapPartitionsExec::new(
                input.clone(),
                node.udf().clone(),
                UserDefinedLogicalNode::schema(node).inner().clone(),
            ))
        } else if let Some(node) =
            node.as_any()
                .downcast_ref::<sail_logical_plan::identity_generate::IdentityGenerateNode>()
        {
            let [input] = physical_inputs else {
                return internal_err!("IdentityGenerate requires one physical input");
            };
            let columns = node
                .columns()
                .iter()
                .map(|column| {
                    Ok(
                        sail_physical_plan::identity_generate::IdentityGenerateColumn {
                            output: column.output.clone(),
                            column_name: column.column_name.clone(),
                            mask: column
                                .mask
                                .as_ref()
                                .map(|mask| input.schema().index_of(mask))
                                .transpose()?,
                            start: column.start,
                            step: column.step,
                            high_water_mark: column.high_water_mark,
                        },
                    )
                })
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            Arc::new(
                sail_physical_plan::identity_generate::IdentityGenerateExec::try_new(
                    input.clone(),
                    columns,
                    None,
                )?,
            )
        } else if let Some(node) = node.as_any().downcast_ref::<MonotonicIdNode>() {
            let [input] = physical_inputs else {
                return internal_err!("MonotonicIdExec requires exactly one physical input");
            };
            Arc::new(MonotonicIdExec::try_new(
                input.clone(),
                node.column_name().to_string(),
                UserDefinedLogicalNode::schema(node).inner().clone(),
            )?)
        } else if let Some(node) = node.as_any().downcast_ref::<SparkPartitionIdNode>() {
            let [input] = physical_inputs else {
                return internal_err!("SparkPartitionIdExec requires exactly one physical input");
            };
            Arc::new(SparkPartitionIdExec::try_new(
                input.clone(),
                node.column_name().to_string(),
                UserDefinedLogicalNode::schema(node).inner().clone(),
            )?)
        } else if let Some(node) = node.as_any().downcast_ref::<SeededRandomNode>() {
            let [logical_input] = logical_inputs else {
                return internal_err!("SeededRandomExec requires exactly one logical input");
            };
            let [input] = physical_inputs else {
                return internal_err!("SeededRandomExec requires exactly one physical input");
            };
            let columns = node
                .columns()
                .iter()
                .map(|column| {
                    Ok(SeededRandomExprColumn {
                        name: column.name.clone(),
                        expr: planner.create_physical_expr(
                            &column.expr,
                            logical_input.schema(),
                            session,
                            planning_ctx,
                        )?,
                        seed: column.seed,
                    })
                })
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            Arc::new(SeededRandomExec::try_new(
                input.clone(),
                columns,
                UserDefinedLogicalNode::schema(node).inner().clone(),
            )?)
        } else if let Some(node) = node.as_any().downcast_ref::<SortWithinPartitionsNode>() {
            let [input] = physical_inputs else {
                return internal_err!("SortExec requires exactly one physical input");
            };
            let expr = create_physical_sort_exprs(
                node.sort_expr(),
                UserDefinedLogicalNode::schema(node),
                session.execution_props(),
                planning_ctx,
            )?;
            let Some(ordering) = LexOrdering::new(expr) else {
                return internal_err!("SortExec requires at least one sort expression");
            };
            let sort = SortExec::new(ordering, input.clone())
                .with_fetch(node.fetch())
                .with_preserve_partitioning(true);
            Arc::new(sort)
        } else if let Some(node) = node.as_any().downcast_ref::<RequiredSortNode>() {
            let [input] = physical_inputs else {
                return internal_err!("RequiredSort requires exactly one physical input");
            };
            let expr = create_physical_sort_exprs(
                node.sort_expr(),
                UserDefinedLogicalNode::schema(node),
                session.execution_props(),
                planning_ctx,
            )?;
            let Some(ordering) = LexOrdering::new(expr) else {
                return internal_err!("RequiredSort requires at least one sort expression");
            };
            let sort = SortExec::new(ordering, input.clone())
                .with_fetch(node.fetch())
                .with_preserve_partitioning(node.preserve_partitioning());
            let requirements = OrderingRequirements::from(sort.expr().clone());
            let distribution = sort
                .input_distribution_requirements()
                .into_per_child()
                .swap_remove(0);
            Arc::new(OutputRequirementExec::new(
                Arc::new(sort),
                Some(requirements),
                distribution,
                node.fetch(),
            ))
        } else if let Some(node) = node.as_any().downcast_ref::<TailNode>() {
            let [input] = physical_inputs else {
                return internal_err!("TailExec requires exactly one physical input");
            };
            if node.fetch() == 0 {
                // Remove producers before distributed job planning, not just at execution.
                Arc::new(EmptyExec::new(input.schema()))
            } else {
                Arc::new(TailExec::new(input.clone(), node.fetch()))
            }
        } else if let Some(node) = node.as_any().downcast_ref::<SchemaPivotNode>() {
            let [input] = physical_inputs else {
                return internal_err!("SchemaPivotExec requires exactly one physical input");
            };
            Arc::new(SchemaPivotExec::new(
                input.clone(),
                node.names().to_vec(),
                node.schema().inner().clone(),
            ))
        } else if let Some(node) = node.as_any().downcast_ref::<ExplicitRepartitionNode>() {
            let [input] = physical_inputs else {
                return internal_err!(
                    "ExplicitRepartitionExec requires exactly one physical input"
                );
            };
            if let ExplicitRepartitionKind::Range {
                sorts,
                sample_size_per_partition,
            } = node.kind()
            {
                plan_range_repartition(
                    node,
                    input,
                    sorts,
                    *sample_size_per_partition,
                    session,
                    planning_ctx,
                )
                .await?
            } else {
                let partitioning = plan_explicit_partitioning(
                    planner,
                    UserDefinedLogicalNode::schema(node),
                    input.as_ref(),
                    node.num_partitions(),
                    node.kind(),
                    session,
                    planning_ctx,
                )?;
                Arc::new(ExplicitRepartitionExec::new(input.clone(), partitioning))
            }
        } else if node.as_any().is::<StreamSourceAdapterNode>() {
            let [input] = physical_inputs else {
                return internal_err!("StreamSourceExec requires exactly one physical input");
            };
            Arc::new(StreamSourceAdapterExec::new(input.clone()))
        } else if let Some(node) = node.as_any().downcast_ref::<StreamSourceWrapperNode>() {
            let plan = node
                .source()
                .scan(session, node.projection(), node.filters(), node.fetch())
                .await?;
            match node.names() {
                Some(names) => {
                    let names = to_flow_event_field_names(names);
                    let projection = node.projection().map(|x| to_flow_event_projection(x));
                    rename_projected_physical_plan(plan, &names, projection.as_deref())?
                }
                None => plan,
            }
        } else if let Some(node) = node.as_any().downcast_ref::<StreamLimitNode>() {
            let [input] = physical_inputs else {
                return internal_err!("StreamLimitExec requires exactly one physical input");
            };
            Arc::new(StreamLimitExec::try_new(
                input.clone(),
                node.skip(),
                node.fetch(),
            )?)
        } else if let Some(node) = node.as_any().downcast_ref::<StreamFilterNode>() {
            let [logical_input] = logical_inputs else {
                return internal_err!("StreamFilterExec requires exactly one logical input");
            };
            let [input] = physical_inputs else {
                return internal_err!("StreamFilterExec requires exactly one physical input");
            };
            let predicate = planner.create_physical_expr(
                node.predicate(),
                logical_input.schema(),
                session,
                planning_ctx,
            )?;
            Arc::new(StreamFilterExec::try_new(input.clone(), predicate)?)
        } else if node.as_any().is::<StreamCollectorNode>() {
            let [input] = physical_inputs else {
                return internal_err!("StreamCollectorExec requires exactly one physical input");
            };
            Arc::new(StreamCollectorExec::try_new(input.clone())?)
        } else if let Some(node) = node.as_any().downcast_ref::<CatalogCommandNode>() {
            let schema = node.schema().inner().clone();
            Arc::new(
                CatalogCommandExec::new(node.command().clone(), schema)
                    .with_reservation(node.reservation().cloned()),
            )
        } else if let Some(node) = node.as_any().downcast_ref::<LakeProcedureNode>() {
            let [input] = physical_inputs else {
                return internal_err!("LakeProcedure requires exactly one physical input");
            };
            sail_iceberg::physical_plan::validate_iceberg_procedure_call_identity(
                input,
                node.call(),
            )?;
            let procedure = LakeProcedureExec::try_new(
                node.call().clone(),
                input.clone(),
                node.root_placement(),
            )?
            .with_reservation(node.reservation().cloned());
            Arc::new(procedure)
        } else if let Some(node) = node.as_any().downcast_ref::<AccessCleanupNode>() {
            let [input] = physical_inputs else {
                return internal_err!("AccessCleanupExec requires exactly one physical input");
            };
            Arc::new(AccessCleanupExec::new(
                Arc::clone(input),
                node.cleanups().to_vec(),
            ))
        } else if let Some(node) = node.as_any().downcast_ref::<BarrierNode>() {
            let (plan, preconditions) = physical_inputs.split_last().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(format!(
                    "{} requires at least one physical input",
                    BarrierExec::static_name()
                ))
            })?;
            if preconditions.is_empty()
                || (node.skip_preconditions_on_empty_exec() && plan.is::<EmptyExec>())
            {
                plan.clone()
            } else {
                Arc::new(BarrierExec::new(preconditions.to_vec(), plan.clone()))
            }
        } else {
            return internal_err!("unsupported logical extension node: {:?}", node);
        };
        Ok(Some(plan))
    }
}

// Column ordinals survive logical/storage renames; names may be duplicated or synthetic.
fn checkpoint_schema_partitioning(
    partitioning: &Partitioning,
    schema: &datafusion::arrow::datatypes::Schema,
) -> datafusion_common::Result<Partitioning> {
    match partitioning {
        Partitioning::RoundRobinBatch(partitions) => Ok(Partitioning::RoundRobinBatch(*partitions)),
        Partitioning::Hash(expressions, partitions) => Ok(Partitioning::Hash(
            expressions
                .iter()
                .map(|expression| checkpoint_schema_expression(Arc::clone(expression), schema))
                .collect::<datafusion_common::Result<Vec<_>>>()?,
            *partitions,
        )),
        Partitioning::Range(range) => Ok(Partitioning::Range(RangePartitioning::try_new(
            checkpoint_schema_ordering(range.ordering(), schema)?,
            range.split_points().to_vec(),
        )?)),
        Partitioning::UnknownPartitioning(partitions) => {
            Ok(Partitioning::UnknownPartitioning(*partitions))
        }
    }
}

fn checkpoint_schema_ordering(
    ordering: &LexOrdering,
    schema: &datafusion::arrow::datatypes::Schema,
) -> datafusion_common::Result<LexOrdering> {
    let expressions = ordering
        .iter()
        .map(|sort| {
            Ok(PhysicalSortExpr::new(
                checkpoint_schema_expression(Arc::clone(&sort.expr), schema)?,
                sort.options,
            ))
        })
        .collect::<datafusion_common::Result<Vec<_>>>()?;
    LexOrdering::new(expressions)
        .ok_or_else(|| internal_datafusion_err!("checkpoint output ordering cannot be empty"))
}

fn checkpoint_schema_expression(
    expression: Arc<dyn PhysicalExpr>,
    schema: &datafusion::arrow::datatypes::Schema,
) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
    expression
        .transform_down(|expression| {
            let Some(column) = expression.downcast_ref::<Column>() else {
                return Ok(Transformed::no(expression));
            };
            let field = schema.fields().get(column.index()).ok_or_else(|| {
                internal_datafusion_err!(
                    "checkpoint property references column {} at invalid index {}",
                    column.name(),
                    column.index()
                )
            })?;
            Ok(Transformed::yes(
                Arc::new(Column::new(field.name(), column.index())) as Arc<dyn PhysicalExpr>,
            ))
        })
        .data()
}

/// Spark samples at most this many rows in total for range repartitioning.
const RANGE_SAMPLE_SIZE_LIMIT: f64 = 1e6;

/// Plans range repartitioning with split points from a sample of the input,
/// like Spark's `RangePartitioner`.
///
/// The sample computes the planned input again, as in Spark. It runs when the
/// query runs, not here, so planning and EXPLAIN do not read the input.
/// <https://github.com/apache/spark/blob/v4.1.0/core/src/main/scala/org/apache/spark/Partitioner.scala>
async fn plan_range_repartition(
    node: &ExplicitRepartitionNode,
    input: &Arc<dyn ExecutionPlan>,
    sorts: &[SortExpr],
    sample_size_per_partition: i32,
    session: &dyn Session,
    planning_ctx: &PhysicalPlanningContext,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    // Step 1: the number of partitions. The resolver uses `spark.sql.shuffle.partitions`
    // when the count is omitted, and rejects zero, so both are internal errors here.
    let num_partitions = match node.num_partitions() {
        Some(0) => return internal_err!("number of explicit partitions cannot be zero"),
        Some(num_partitions) => num_partitions,
        None => return internal_err!("range repartitioning requires a partition count"),
    };
    // Step 2: the physical range ordering. The resolver removes repeated keys, but the
    // optimizer can still make two keys equal, as it simplifies `id + 0` to `id`.
    // A repeated key cannot break a tie, so `LexOrdering::new` keeps only its first
    // sort order. The sample computes the keys of this ordering.
    let ordering = create_physical_sort_exprs(
        sorts,
        UserDefinedLogicalNode::schema(node),
        session.execution_props(),
        planning_ctx,
    )?;
    let Some(ordering) = LexOrdering::new(ordering) else {
        return internal_err!("range repartitioning requires at least one sort key");
    };
    // Step 3: the cases that need no sample. One partition needs no split points.
    // The sample size is checked only when Sail samples, as in Spark.
    // Sampling an unbounded input would never finish.
    if num_partitions == 1 {
        return Ok(Arc::new(ExplicitRepartitionExec::new(
            Arc::clone(input),
            Partitioning::UnknownPartitioning(1),
        )));
    }
    if sample_size_per_partition <= 0 {
        // Spark fails a `require`, which raises `IllegalArgumentException`.
        // An Arrow invalid argument error reaches the client as that class. It is
        // external because `CommonErrorCause::build` drops the class of
        // `DataFusionError::ArrowError` (see the TODO there). Use that variant once it is fixed.
        return Err(DataFusionError::External(Box::new(
            ArrowError::InvalidArgumentError(format!(
                "requirement failed: Sample points per partition must be greater than 0 but found {sample_size_per_partition}"
            )),
        )));
    }
    if input.boundedness().is_unbounded() {
        return not_impl_err!("range repartitioning of unbounded input");
    }
    // Step 4: the node runs the sample when the query runs and picks the split points
    // from it. The query then computes the planned input again and shuffles it.
    let sample = plan_range_sample(
        input,
        &ordering,
        num_partitions,
        sample_size_per_partition,
        session,
    )?;
    Ok(Arc::new(RangeRepartitionExec::try_new(
        Arc::clone(input),
        Arc::new(sample),
        ordering,
    )?))
}

/// Plans the sample of a range repartitioning from its planned input.
fn plan_range_sample(
    input: &Arc<dyn ExecutionPlan>,
    ordering: &LexOrdering,
    num_partitions: usize,
    sample_size_per_partition: i32,
    session: &dyn Session,
) -> datafusion_common::Result<RangeSample> {
    // Step 1: the sample projects the range keys from a copy of the input. The main
    // query runs the input too, and a plan node can run only once, so the copy gets
    // its own execution state. A range repartitioning in the input keeps its sample
    // in the copy, so that sample still runs once.
    let keys = ordering
        .iter()
        .enumerate()
        .map(|(i, sort)| ProjectionExpr::new(Arc::clone(&sort.expr), format!("key_{i}")))
        .collect::<Vec<_>>();
    let sample: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        keys,
        reset_plan_states(Arc::clone(input))?,
    )?);
    // Step 2: the physical optimizer runs on the main query after this node is planned,
    // and the sample is not part of it, so the sample is optimized here. This pushes
    // the projection into the scan. The main query path also runs
    // `ensure_scalar_subquery_nullability` after optimizing, so the sample does too.
    let Some(state) = session.as_any().downcast_ref::<SessionState>() else {
        return internal_err!("range repartitioning requires a session state");
    };
    let sample = state
        .physical_optimizers()
        .iter()
        .try_fold(sample, |plan, rule| {
            rule.optimize(plan, state.config_options())
        })?;
    let sample = ensure_scalar_subquery_nullability(sample)?;
    // Step 3: the sample sizes, as in Spark. `sample_size` is the total number of rows
    // wanted. Each input partition keeps `partition_sample_size` rows. For example,
    // 200 partitions and 8 input partitions give 20,000 in total and 7,500 per partition.
    let sample_size =
        (f64::from(sample_size_per_partition) * num_partitions as f64).min(RANGE_SAMPLE_SIZE_LIMIT);
    let input_partitions = sample.output_partitioning().partition_count().max(1);
    // Spark samples three times as many rows as it needs, in case the input is uneven.
    let partition_sample_size = (3.0 * sample_size / input_partitions as f64).ceil() as usize;
    let sample = Arc::new(RangePartitionSampleExec::try_new(
        sample,
        partition_sample_size.max(1),
    )?);
    RangeSample::try_new(
        sample,
        sample_size,
        ordering.iter().map(|x| x.options).collect(),
        num_partitions,
    )
}

/// Plans the explicit repartitioning emitted by the logical planner.
/// Empty expressions keep round-robin explicit here, while hash repartitioning
/// and `UnknownPartitioning(1)` are normalized later by `RewriteExplicitRepartition`.
/// Range repartitioning needs a sample of the input, so `plan_range_repartition` plans it.
fn plan_explicit_partitioning(
    planner: &dyn PhysicalPlanner,
    schema: &DFSchema,
    input: &dyn ExecutionPlan,
    num_partitions: Option<usize>,
    kind: &ExplicitRepartitionKind,
    session: &dyn Session,
    planning_ctx: &PhysicalPlanningContext,
) -> datafusion_common::Result<Partitioning> {
    let input_partition_count = input.properties().output_partitioning().partition_count();
    match kind {
        ExplicitRepartitionKind::Coalesce => match num_partitions {
            Some(0) => internal_err!("number of explicit partitions cannot be zero"),
            Some(num_partitions) => Ok(Partitioning::UnknownPartitioning(
                num_partitions.min(input_partition_count),
            )),
            None => internal_err!("explicit coalesce requires a target partition count"),
        },
        ExplicitRepartitionKind::RoundRobin => match num_partitions {
            Some(0) => internal_err!("number of explicit partitions cannot be zero"),
            Some(num_partitions) => Ok(Partitioning::RoundRobinBatch(num_partitions)),
            None => {
                internal_err!("explicit round-robin repartition requires a target partition count")
            }
        },
        ExplicitRepartitionKind::Range { .. } => {
            internal_err!("range repartitioning must be planned with sampled split points")
        }
        ExplicitRepartitionKind::Hash(expressions) => {
            if expressions.is_empty() {
                return internal_err!(
                    "explicit hash repartitioning requires at least one partitioning expression"
                );
            }
            // The resolver uses `spark.sql.shuffle.partitions` when the count is omitted.
            let num_partitions = match num_partitions {
                Some(0) => return internal_err!("number of explicit partitions cannot be zero"),
                Some(num_partitions) => num_partitions,
                None => {
                    return internal_err!(
                        "explicit hash repartitioning requires a partition count"
                    );
                }
            };
            let expressions = expressions
                .iter()
                .map(|e| planner.create_physical_expr(e, schema, session, planning_ctx))
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            Ok(Partitioning::Hash(expressions, num_partitions))
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, Int64Array};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
    use datafusion::catalog::TableFunctionArgs;
    use datafusion::datasource::{MemTable, provider_as_source};
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::execution::{SessionState, SessionStateBuilder};
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::{collect, collect_partitioned, displayable};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_common::{ScalarValue, ToDFSchema};
    use datafusion_expr::{
        AggregateUDF, ColumnarValue, Expr, LogicalPlanBuilder, ScalarUDF, TableSource, Volatility,
        cast, col, create_udf, lit, rollup, scalar_subquery, when,
    };
    use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;
    use object_store::memory::InMemory;
    use sail_common::spec;
    use sail_common_datafusion::min_max::min_max_agg::Max;
    use sail_function::scalar::math::random::Random;
    use sail_plan::config::PlanConfig;

    use super::*;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    #[test]
    fn scalar_subquery_projection_allows_zero_row_null() -> datafusion_common::Result<()> {
        use datafusion::logical_expr::physical_planning_context::{
            ScalarSubqueryResults, SubqueryIndex,
        };
        use datafusion::physical_expr::expressions::BinaryExpr;

        let input_schema = schema();
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&input_schema)));
        let scalar = Arc::new(ScalarSubqueryExpr::new(
            DataType::Int64,
            false,
            SubqueryIndex::new(0),
            ScalarSubqueryResults::new(1),
        ));
        let shifted = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            datafusion_expr::Operator::Plus,
            scalar,
        ));
        let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            [ProjectionExpr::new(shifted, "shifted")],
            input,
        )?);

        assert!(!projection.schema().field(0).is_nullable());
        let projection = ensure_scalar_subquery_nullability(projection)?;
        assert!(projection.schema().field(0).is_nullable());
        Ok(())
    }

    fn memory_source(values: Vec<i64>) -> datafusion_common::Result<Arc<dyn TableSource>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(values)),
            ],
        )?;
        Ok(provider_as_source(Arc::new(MemTable::try_new(
            schema,
            vec![vec![batch]],
        )?)))
    }

    /// Builds `(SELECT <column> FROM scan WHERE k = 2)` the way Sail resolves a CTE
    /// reference, where both the CTE body and the reference get fresh output names.
    fn renamed_scalar_subquery(
        scan: &LogicalPlan,
        column: &str,
        body_name: &str,
        reference_name: &str,
    ) -> datafusion_common::Result<Expr> {
        let subquery = LogicalPlanBuilder::from(scan.clone())
            .filter(col("k").eq(lit(2_i64)))?
            .project(vec![col(column).alias(body_name)])?
            .alias("cte")?
            .project(vec![
                Expr::Column(datafusion_common::Column::new(Some("cte"), body_name))
                    .alias(reference_name),
            ])?
            .build()?;
        Ok(scalar_subquery(Arc::new(subquery)))
    }

    async fn plan_and_collect(
        plan: LogicalPlan,
    ) -> datafusion_common::Result<(String, RecordBatch)> {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(new_query_planner())
            .build();
        let context = SessionContext::new_with_state(state);
        let state = context.state();
        let physical = state
            .query_planner()
            .create_physical_plan(&plan, &state)
            .await?;
        let display = displayable(physical.as_ref()).indent(false).to_string();
        let schema = physical.schema();
        let batches = collect(physical, context.task_ctx()).await?;
        Ok((display, concat_batches(&schema, &batches)?))
    }

    /// Builds `(SELECT max(<column>) FROM <scan>)` the way Sail resolves a table reference,
    /// where each reference gets fresh column names and the aggregate is aliased above it.
    fn aggregate_scalar_subquery(
        scan: LogicalPlanBuilder,
        column: Expr,
        input_name: &str,
        output_name: &str,
    ) -> datafusion_common::Result<Expr> {
        let max = AggregateUDF::from(Max::new()).call(vec![col(input_name)]);
        let subquery = scan
            .project(vec![column.alias(input_name)])?
            .aggregate(Vec::<Expr>::new(), vec![max.clone()])?
            .project(vec![max.alias(output_name)])?
            .build()?;
        Ok(scalar_subquery(Arc::new(subquery)))
    }

    #[tokio::test]
    async fn scalar_subqueries_differing_in_generated_names_share_one_execution()
    -> datafusion_common::Result<()> {
        let left = memory_source(vec![10, 20])?;
        let right = memory_source(vec![100, 200])?;
        let scan = |name: &str, source: &Arc<dyn TableSource>| {
            LogicalPlanBuilder::scan(name, Arc::clone(source), None)
        };
        let join = || scan("a", &left)?.cross_join(scan("b", &right)?.build()?);
        // A CTE whose first reference reads the body directly, while later references
        // rename its columns. Both compute the same as reading the table directly.
        let cte = || {
            scan("t", &left)?
                .project(vec![col("t.v").alias("#20")])?
                .alias("cte")
        };
        let renamed_cte = || cte()?.project(vec![col("cte.#20").alias("#30")]);
        // A projection that only renames the columns, and one that also sets field metadata.
        let renamed = |metadata: Option<BTreeMap<String, String>>| {
            scan("t", &left)?.project(vec![
                col("t.k").alias("#40"),
                col("t.v").alias_with_metadata("#41", metadata.map(Into::into)),
            ])
        };
        let metadata = BTreeMap::from([("key".to_string(), "value".to_string())]);
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![
                aggregate_scalar_subquery(scan("t", &left)?, col("t.v"), "#1", "#2")?.alias("a"),
                // Fresh names and another spelling of the table name are the same computation.
                aggregate_scalar_subquery(scan("T", &left)?, col("T.v"), "#3", "#4")?.alias("b"),
                // A different column is a different computation.
                aggregate_scalar_subquery(scan("t", &left)?, col("t.k"), "#5", "#6")?.alias("c"),
                // The same column of different relations is a different computation.
                aggregate_scalar_subquery(join()?, col("a.v"), "#7", "#8")?.alias("d"),
                aggregate_scalar_subquery(join()?, col("b.v"), "#9", "#10")?.alias("e"),
                aggregate_scalar_subquery(cte()?, col("cte.#20"), "#21", "#22")?.alias("f"),
                aggregate_scalar_subquery(renamed_cte()?, col("#30"), "#31", "#32")?.alias("g"),
                aggregate_scalar_subquery(renamed(None)?, col("#41"), "#42", "#43")?.alias("h"),
                aggregate_scalar_subquery(renamed(Some(metadata))?, col("#41"), "#44", "#45")?
                    .alias("i"),
            ])?
            .build()?;

        let (display, batch) = plan_and_collect(plan).await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=5"),
            "{display}"
        );
        let values = batch
            .columns()
            .iter()
            .map(|column| column.as_primitive::<Int64Type>().value(0))
            .collect::<Vec<_>>();
        assert_eq!(values, [20, 20, 2, 20, 200, 20, 20, 20, 20]);
        Ok(())
    }

    #[tokio::test]
    async fn equivalent_scalar_subqueries_share_one_execution() -> datafusion_common::Result<()> {
        let first = LogicalPlanBuilder::scan("t", memory_source(vec![10, 20])?, None)?.build()?;
        // The same table name and schema with different data: only the source differs.
        let second =
            LogicalPlanBuilder::scan("t", memory_source(vec![100, 200])?, None)?.build()?;
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![
                renamed_scalar_subquery(&first, "v", "#1", "#11")?.alias("a"),
                // The name of an unaliased subquery must survive sharing its body.
                renamed_scalar_subquery(&first, "v", "#2", "#12")?,
                renamed_scalar_subquery(&second, "v", "#3", "#13")?.alias("c"),
                // A different column of the same input is a different computation.
                renamed_scalar_subquery(&first, "k", "#4", "#14")?.alias("d"),
            ])?
            .build()?;

        let (display, batch) = plan_and_collect(plan).await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=3"),
            "{display}"
        );
        let names = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, ["a", "#12", "c", "d"]);
        let values = batch
            .columns()
            .iter()
            .map(|column| column.as_primitive::<Int64Type>().value(0))
            .collect::<Vec<_>>();
        assert_eq!(values, [20, 20, 200, 2]);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_with_literals_of_different_time_zones_are_not_shared()
    -> datafusion_common::Result<()> {
        let scan = LogicalPlanBuilder::scan("t", memory_source(vec![10, 20])?, None)?.build()?;
        // Literal equality ignores the time zone, but the formatted values differ.
        let subquery = |time_zone: Option<&str>, name: &str| -> datafusion_common::Result<Expr> {
            let timestamp = lit(ScalarValue::TimestampMicrosecond(
                Some(1_704_087_000_000_000),
                time_zone.map(Into::into),
            ));
            let subquery = LogicalPlanBuilder::from(scan.clone())
                .filter(col("k").eq(lit(2_i64)))?
                .project(vec![
                    cast(
                        when(col("v").gt(lit(0_i64)), timestamp).end()?,
                        DataType::Utf8,
                    )
                    .alias(name),
                ])?
                .build()?;
            Ok(scalar_subquery(Arc::new(subquery)))
        };
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![
                subquery(None, "#1")?.alias("a"),
                subquery(Some("+05:30"), "#2")?.alias("b"),
            ])?
            .build()?;

        let (display, batch) = plan_and_collect(plan).await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=2"),
            "{display}"
        );
        let values = batch
            .columns()
            .iter()
            .map(|column| column.as_string::<i32>().value(0).to_string())
            .collect::<Vec<_>>();
        assert_ne!(values[0], values[1]);
        Ok(())
    }

    #[tokio::test]
    async fn coerced_scalar_subqueries_share_one_execution() -> datafusion_common::Result<()> {
        let scan = LogicalPlanBuilder::scan("t", memory_source(vec![10, 20])?, None)?.build()?;
        // Type coercion casts the renamed output of each reference.
        let subquery = |body_name: &str, reference_name: &str| -> datafusion_common::Result<Expr> {
            let subquery = LogicalPlanBuilder::from(scan.clone())
                .filter(col("k").eq(lit(2_i64)))?
                .project(vec![col("v").alias(body_name)])?
                .alias("cte")?
                .project(vec![cast(
                    Expr::Column(datafusion_common::Column::new(Some("cte"), body_name))
                        .alias(reference_name),
                    DataType::Float64,
                )])?
                .build()?;
            Ok(scalar_subquery(Arc::new(subquery)))
        };
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![
                subquery("#1", "#11")?.alias("a"),
                subquery("#2", "#12")?.alias("b"),
            ])?
            .build()?;

        let (display, batch) = plan_and_collect(plan).await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=1"),
            "{display}"
        );
        let values = batch
            .columns()
            .iter()
            .map(|column| column.as_primitive::<Float64Type>().value(0))
            .collect::<Vec<_>>();
        assert_eq!(values, [20.0, 20.0]);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_in_grouping_sets_are_not_rewritten() -> datafusion_common::Result<()>
    {
        let scan = LogicalPlanBuilder::scan("t", memory_source(vec![10, 20])?, None)?.build()?;
        let plan = LogicalPlanBuilder::empty(true)
            .aggregate(
                vec![rollup(vec![
                    renamed_scalar_subquery(&scan, "v", "#1", "#11")?,
                    renamed_scalar_subquery(&scan, "v", "#2", "#12")?,
                ])],
                Vec::<Expr>::new(),
            )?
            .build()?;

        let (display, _) = plan_and_collect(plan).await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=2"),
            "{display}"
        );
        Ok(())
    }

    /// Builds a range the way Sail resolves `spark.range`, which gives each reference a
    /// generated output name.
    fn range(name: &str, end: i64) -> datafusion_common::Result<LogicalPlan> {
        Ok(LogicalPlan::Extension(datafusion_expr::Extension {
            node: Arc::new(RangeNode::try_new(name.to_string(), 0, end, 1, 2)?),
        }))
    }

    /// Builds `(SELECT max(<input>) FROM <input>)` with the aggregate aliased above it.
    fn max_scalar_subquery(
        input: LogicalPlan,
        input_name: &str,
        output_name: &str,
    ) -> datafusion_common::Result<Expr> {
        let max = Arc::new(AggregateUDF::new_from_impl(Max::new()));
        let subquery = LogicalPlanBuilder::from(input)
            .aggregate(Vec::<Expr>::new(), vec![max.call(vec![col(input_name)])])?
            .build()?;
        let aggregate = subquery.schema().field(0).name().clone();
        let subquery = LogicalPlanBuilder::from(subquery)
            .project(vec![col(aggregate).alias(output_name)])?
            .build()?;
        Ok(scalar_subquery(Arc::new(subquery)))
    }

    async fn plan_two_scalar_subqueries(
        a: Expr,
        b: Expr,
    ) -> datafusion_common::Result<(String, RecordBatch)> {
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![a.alias("a"), b.alias("b")])?
            .build()?;
        plan_and_collect(plan).await
    }

    fn int64_values(batch: &RecordBatch) -> Vec<i64> {
        batch
            .columns()
            .iter()
            .map(|column| column.as_primitive::<Int64Type>().value(0))
            .collect()
    }

    #[tokio::test]
    async fn scalar_subqueries_over_ranges_are_shared() -> datafusion_common::Result<()> {
        let (display, batch) = plan_two_scalar_subqueries(
            max_scalar_subquery(range("#1", 10)?, "#1", "#2")?,
            max_scalar_subquery(range("#3", 10)?, "#3", "#4")?,
        )
        .await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=1"),
            "{display}"
        );
        assert_eq!(int64_values(&batch), vec![9, 9]);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_over_different_ranges_are_not_shared()
    -> datafusion_common::Result<()> {
        let (display, batch) = plan_two_scalar_subqueries(
            max_scalar_subquery(range("#1", 10)?, "#1", "#2")?,
            max_scalar_subquery(range("#3", 20)?, "#3", "#4")?,
        )
        .await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=2"),
            "{display}"
        );
        assert_eq!(int64_values(&batch), vec![9, 19]);
        Ok(())
    }

    /// Builds a scan of the `range` table function the way Sail resolves `range(<args>)` in
    /// SQL, which creates a new table source for every reference.
    fn range_table_scan(name: &str, args: &[i64]) -> datafusion_common::Result<LogicalPlan> {
        let function = sail_plan::function::get_built_in_table_function("range")
            .map_err(|e| internal_datafusion_err!("{e}"))?;
        let state = SessionContext::new().state();
        let args = args.iter().map(|arg| lit(*arg)).collect::<Vec<_>>();
        let provider =
            function.create_table_provider_with_args(TableFunctionArgs::new(&args, &state))?;
        LogicalPlanBuilder::scan("range", provider_as_source(provider), None)?
            .project(vec![col("id").alias(name)])?
            .build()
    }

    #[tokio::test]
    async fn zero_tail_removes_input_before_distributed_planning() -> datafusion_common::Result<()>
    {
        let fail = create_udf(
            "tail_input_error",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Volatile,
            Arc::new(|_| datafusion_common::exec_err!("tail input evaluated")),
        );
        let input = LogicalPlanBuilder::from(range_table_scan("id", &[0, 10, 1, 4])?)
            .project(vec![fail.call(vec![col("id")]).alias("value")])?
            .build()?;
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(new_query_planner())
            .build();
        let context = SessionContext::new_with_state(state);
        let state = context.state();
        let physical_input = state
            .query_planner()
            .create_physical_plan(&input, &state)
            .await?;
        assert_eq!(physical_input.output_partitioning().partition_count(), 4);
        for fetch in [0, 1] {
            let logical = LogicalPlan::Extension(datafusion_expr::Extension {
                node: Arc::new(TailNode::new(Arc::new(input.clone()), fetch)),
            });
            let physical = state
                .query_planner()
                .create_physical_plan(&logical, &state)
                .await?;
            assert_eq!(physical.schema(), input.schema().inner().clone());
            if fetch == 0 {
                // A local execute() shortcut is insufficient: the cluster scheduler
                // must not see any upstream producer stages in the physical plan.
                assert!(physical.is::<EmptyExec>());
                assert!(physical.children().is_empty());
                assert!(collect(physical, context.task_ctx()).await?.is_empty());
            } else {
                let error = collect(physical, context.task_ctx()).await.unwrap_err();
                assert!(
                    error.to_string().contains("tail input evaluated"),
                    "{error}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_over_range_table_functions_are_shared()
    -> datafusion_common::Result<()> {
        let (display, batch) = plan_two_scalar_subqueries(
            max_scalar_subquery(range_table_scan("#1", &[10])?, "#1", "#2")?,
            max_scalar_subquery(range_table_scan("#3", &[10])?, "#3", "#4")?,
        )
        .await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=1"),
            "{display}"
        );
        assert_eq!(int64_values(&batch), vec![9, 9]);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_over_different_range_table_functions_are_not_shared()
    -> datafusion_common::Result<()> {
        let (display, batch) = plan_two_scalar_subqueries(
            max_scalar_subquery(range_table_scan("#1", &[10])?, "#1", "#2")?,
            max_scalar_subquery(range_table_scan("#3", &[20])?, "#3", "#4")?,
        )
        .await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=2"),
            "{display}"
        );
        assert_eq!(int64_values(&batch), vec![9, 19]);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_over_range_table_functions_with_different_partitions_are_not_shared()
    -> datafusion_common::Result<()> {
        let (display, batch) = plan_two_scalar_subqueries(
            max_scalar_subquery(range_table_scan("#1", &[0, 10, 1, 2])?, "#1", "#2")?,
            max_scalar_subquery(range_table_scan("#3", &[0, 10, 1, 3])?, "#3", "#4")?,
        )
        .await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=2"),
            "{display}"
        );
        assert_eq!(int64_values(&batch), vec![9, 9]);
        Ok(())
    }

    /// Builds `SELECT <name> FROM range(10) SORT BY <name>` with a required sort and a
    /// fetch above it, the way Sail keeps the sort below an ordered aggregate.
    fn sorted_range(name: &str, asc: bool) -> datafusion_common::Result<LogicalPlan> {
        let sort = vec![col(name).sort(asc, true)];
        let sort_within_partitions = LogicalPlan::Extension(datafusion_expr::Extension {
            node: Arc::new(SortWithinPartitionsNode::new(
                Arc::new(range(name, 10)?),
                sort.clone(),
                None,
            )),
        });
        Ok(LogicalPlan::Extension(datafusion_expr::Extension {
            node: Arc::new(RequiredSortNode::new(
                Arc::new(sort_within_partitions),
                sort,
                Some(1),
                false,
            )),
        }))
    }

    #[tokio::test]
    async fn scalar_subqueries_over_sorts_are_shared() -> datafusion_common::Result<()> {
        let (display, batch) = plan_two_scalar_subqueries(
            max_scalar_subquery(sorted_range("#1", false)?, "#1", "#2")?,
            max_scalar_subquery(sorted_range("#3", false)?, "#3", "#4")?,
        )
        .await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=1"),
            "{display}"
        );
        assert_eq!(int64_values(&batch), vec![9, 9]);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_over_different_sorts_are_not_shared() -> datafusion_common::Result<()>
    {
        let (display, batch) = plan_two_scalar_subqueries(
            max_scalar_subquery(sorted_range("#1", false)?, "#1", "#2")?,
            max_scalar_subquery(sorted_range("#3", true)?, "#3", "#4")?,
        )
        .await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=2"),
            "{display}"
        );
        assert_eq!(int64_values(&batch), vec![9, 0]);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_over_monotonic_ids_are_shared() -> datafusion_common::Result<()> {
        let monotonic_id = |input: &str, output: &str| -> datafusion_common::Result<LogicalPlan> {
            Ok(LogicalPlan::Extension(datafusion_expr::Extension {
                node: Arc::new(MonotonicIdNode::try_new(
                    Arc::new(range(input, 10)?),
                    output.to_string(),
                )?),
            }))
        };
        let (display, batch) = plan_two_scalar_subqueries(
            max_scalar_subquery(monotonic_id("#1", "#2")?, "#2", "#3")?,
            max_scalar_subquery(monotonic_id("#4", "#5")?, "#5", "#6")?,
        )
        .await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=1"),
            "{display}"
        );
        let values = int64_values(&batch);
        assert_eq!(values[0], values[1]);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subqueries_over_seeded_random_values_are_shared()
    -> datafusion_common::Result<()> {
        let random = ScalarUDF::from(Random::new());
        let subquery = |seed: Vec<Expr>, name: &str| -> datafusion_common::Result<Expr> {
            let subquery = LogicalPlanBuilder::empty(true)
                .project(vec![random.call(seed).alias(name)])?
                .build()?;
            Ok(scalar_subquery(Arc::new(subquery)))
        };

        // A null seed is zero, as in Spark.
        for seed in [lit(42_i64), lit(ScalarValue::Int64(None))] {
            let (display, batch) = plan_two_scalar_subqueries(
                subquery(vec![seed.clone()], "#1")?,
                subquery(vec![seed], "#2")?,
            )
            .await?;
            assert!(
                display.contains("ScalarSubqueryExec: subqueries=1"),
                "{display}"
            );
            let values = batch
                .columns()
                .iter()
                .map(|column| column.as_primitive::<Float64Type>().value(0))
                .collect::<Vec<_>>();
            assert_eq!(values[0], values[1]);
        }

        for (a, b) in [(vec![lit(42_i64)], vec![lit(43_i64)]), (vec![], vec![])] {
            let (display, _) =
                plan_two_scalar_subqueries(subquery(a, "#1")?, subquery(b, "#2")?).await?;
            assert!(
                display.contains("ScalarSubqueryExec: subqueries=2"),
                "{display}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn volatile_scalar_subqueries_are_not_shared() -> datafusion_common::Result<()> {
        let volatile = create_udf(
            "volatile",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Volatile,
            Arc::new(
                |args: &[ColumnarValue]| -> datafusion_common::Result<ColumnarValue> {
                    Ok(args[0].clone())
                },
            ),
        );
        let subquery = |name: &str| -> datafusion_common::Result<Expr> {
            let subquery = LogicalPlanBuilder::empty(true)
                .project(vec![volatile.call(vec![lit(1_i64)]).alias(name)])?
                .build()?;
            Ok(scalar_subquery(Arc::new(subquery)))
        };
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![subquery("#1")?.alias("a"), subquery("#2")?.alias("b")])?
            .build()?;

        let (display, _) = plan_and_collect(plan).await?;

        assert!(
            display.contains("ScalarSubqueryExec: subqueries=2"),
            "{display}"
        );
        Ok(())
    }

    #[test]
    fn checkpoint_properties_map_columns_to_target_schema_by_position() {
        let target_schema = Schema::new(vec![
            Field::new("_c0", DataType::Int64, false),
            Field::new("_c1", DataType::Int64, false),
        ]);
        let first = Arc::new(Column::new("value", 0)) as Arc<dyn PhysicalExpr>;
        let second = Arc::new(Column::new("value", 1)) as Arc<dyn PhysicalExpr>;
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(first)]).unwrap();

        let partitioning =
            checkpoint_schema_partitioning(&Partitioning::Hash(vec![second], 2), &target_schema)
                .unwrap();
        let ordering = checkpoint_schema_ordering(&ordering, &target_schema).unwrap();

        let Partitioning::Hash(expressions, 2) = partitioning else {
            panic!("expected hash partitioning");
        };
        let partition_column = expressions[0].downcast_ref::<Column>().unwrap();
        assert_eq!(partition_column.name(), "_c1");
        assert_eq!(partition_column.index(), 1);
        let ordering_column = ordering.first().expr.downcast_ref::<Column>().unwrap();
        assert_eq!(ordering_column.name(), "_c0");
        assert_eq!(ordering_column.index(), 0);
    }

    /// Plans and runs a Parquet write of a range with two partitions to an
    /// in-memory object store. Returns the plan text and the files written.
    async fn write_range_to_parquet(
        sort: Option<spec::SortDirection>,
        mode: spec::SaveMode,
        partition_by: &[&str],
        store: Arc<InMemory>,
    ) -> datafusion_common::Result<(String, Vec<String>)> {
        use futures::TryStreamExt;
        use object_store::ObjectStore;

        let runtime_env = Arc::new(RuntimeEnv::default());
        let object_store_url =
            datafusion::execution::object_store::ObjectStoreUrl::parse("memory://")?;
        runtime_env.register_object_store(object_store_url.as_ref(), store.clone());
        let (display, _) =
            write_range_in_session(SessionConfig::new(), runtime_env, sort, mode, partition_by)
                .await?;
        let mut files: Vec<String> = store
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await?;
        files.sort();
        Ok((display, files))
    }

    /// Plans and runs a Parquet write of a range with two partitions to
    /// `memory:///table` in a session with the configuration and the runtime
    /// environment. Returns the plan text and the session.
    async fn write_range_in_session(
        config: SessionConfig,
        runtime_env: Arc<RuntimeEnv>,
        sort: Option<spec::SortDirection>,
        mode: spec::SaveMode,
        partition_by: &[&str],
    ) -> datafusion_common::Result<(String, SessionContext)> {
        let registry = Arc::new(sail_common_datafusion::datasource::DataSourceRegistry::new());
        registry.register_data_source(Arc::new(
            sail_data_source::formats::parquet::ParquetDataSource::default(),
        ))?;
        let config = config.with_extension(registry).with_extension(Arc::new(
            sail_common_datafusion::session::parquet::ParquetWriteConfig::new(
                std::num::NonZeroUsize::MIN,
            ),
        ));
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime_env)
            .with_default_features()
            .with_query_planner(new_query_planner())
            .build();
        let context = SessionContext::new_with_state(state);
        let mut input = spec::QueryPlan::new(spec::QueryNode::Range(spec::Range {
            start: Some(0),
            end: 10,
            step: 1,
            num_partitions: Some(2),
        }));
        if let Some(direction) = sort {
            input = spec::QueryPlan::new(spec::QueryNode::Sort {
                input: Box::new(input),
                order: vec![spec::SortOrder {
                    child: Box::new(spec::Expr::UnresolvedAttribute {
                        name: spec::ObjectName::bare("id"),
                        plan_id: None,
                        is_metadata_column: false,
                    }),
                    direction,
                    null_ordering: spec::NullOrdering::Unspecified,
                }],
                is_global: true,
            });
        }
        let command = spec::Plan::Command(spec::CommandPlan::new(spec::CommandNode::Write(
            spec::Write {
                input: Box::new(input),
                source: Some("parquet".to_string()),
                save_type: spec::SaveType::Path("memory:///table".to_string()),
                mode: Some(mode),
                sort_columns: vec![],
                partitioning_columns: partition_by
                    .iter()
                    .map(|name| spec::Expr::UnresolvedAttribute {
                        name: spec::ObjectName::bare(*name),
                        plan_id: None,
                        is_metadata_column: false,
                    })
                    .collect(),
                clustering_columns: vec![],
                bucket_by: None,
                options: vec![],
            },
        )));
        let physical = sail_plan::resolve_and_execute_plan(
            &context,
            Arc::new(PlanConfig::default()),
            command,
            None,
        )
        .await
        .map_err(|error| internal_datafusion_err!("{error}"))?;
        let display = displayable(physical.as_ref()).indent(true).to_string();
        collect(physical, context.task_ctx()).await?;
        Ok((display, context))
    }

    /// The object stores of a session of Sail come from its own registry,
    /// which gives the multipart upload interface of the in-memory object
    /// store, so the files of the write are multipart uploads that the commit
    /// completes.
    #[tokio::test]
    async fn parquet_write_publishes_multipart_uploads_in_object_store_of_session()
    -> datafusion_common::Result<()> {
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::prelude::ParquetReadOptions;
        use futures::TryStreamExt;
        use sail_common::config::AppConfig;
        use sail_common::runtime::RuntimeHandle;
        use sail_data_source::listing::staging::Publisher;

        use crate::runtime::RuntimeEnvFactory;

        let config = AppConfig::load().map_err(|e| internal_datafusion_err!("{e}"))?;
        let mut factory = RuntimeEnvFactory::new(Arc::new(config), RuntimeHandle::current());
        let session_runtime = factory.create(Ok)?;
        let runtime_env = session_runtime.runtime_env;
        let mut config = SessionConfig::new().with_extension(session_runtime.multipart);
        if let Some(cache) = session_runtime.file_listing_cache {
            config = config.with_extension(cache);
        }
        let (display, context) = write_range_in_session(
            config,
            Arc::clone(&runtime_env),
            None,
            spec::SaveMode::Append,
            &[],
        )
        .await?;
        assert!(display.contains("FileWriteCommitExec"), "{display}");

        let url = ObjectStoreUrl::parse("memory://")?;
        let publisher = Publisher::try_new(&context.task_ctx(), &url)?;
        assert!(matches!(publisher, Publisher::Multipart { .. }));
        let mut files: Vec<String> = runtime_env
            .object_store(&url)?
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await?;
        files.sort();
        assert_eq!(files.len(), 3, "{files:?}");
        assert_eq!(files[0], "table/_SUCCESS");
        assert!(
            files[1..]
                .iter()
                .all(|file| file.starts_with("table/part-") && file.ends_with(".parquet")),
            "{files:?}"
        );
        let rows = context
            .read_parquet("memory:///table/", ParquetReadOptions::default())
            .await?
            .count()
            .await?;
        assert_eq!(rows, 10);
        Ok(())
    }

    #[tokio::test]
    async fn parquet_write_keeps_input_partitions_and_commits() -> datafusion_common::Result<()> {
        let store = Arc::new(InMemory::new());
        let (display, files) =
            write_range_to_parquet(None, spec::SaveMode::Append, &[], store.clone()).await?;
        assert!(display.contains("FileWriteCommitExec"), "{display}");
        assert!(display.contains("CoalescePartitionsExec"), "{display}");
        assert!(display.contains("ParquetWriteExec"), "{display}");
        assert!(!display.contains("DataSinkExec"), "{display}");
        assert!(!display.contains("RepartitionExec"), "{display}");
        assert_eq!(files.len(), 3, "{files:?}");
        assert_eq!(files[0], "table/_SUCCESS");
        assert!(files[1].starts_with("table/part-00000-"), "{files:?}");
        assert!(files[2].starts_with("table/part-00001-"), "{files:?}");
        assert!(files[1].ends_with("-c000.zstd.parquet"), "{files:?}");
        // All files of a write have the same identifier.
        let id = |file: &str| file["table/part-00000-".len()..][..36].to_string();
        assert_eq!(id(&files[1]), id(&files[2]));

        // Another write to the same path replaces the files.
        let (display, overwritten) =
            write_range_to_parquet(None, spec::SaveMode::Overwrite, &[], store.clone()).await?;
        // The commit replaces the files, so the plan does not delete them first.
        assert!(
            display.contains("FileWriteCommitExec: path=table, overwrite"),
            "{display}"
        );
        assert!(!display.contains("FileDeleteExec"), "{display}");
        assert!(!display.contains("BarrierExec"), "{display}");
        assert_eq!(overwritten.len(), 3, "{overwritten:?}");
        assert_eq!(overwritten[0], "table/_SUCCESS");
        assert_ne!(id(&overwritten[1]), id(&files[1]));
        assert_eq!(id(&overwritten[1]), id(&overwritten[2]));
        Ok(())
    }

    #[tokio::test]
    async fn parquet_write_fails_when_all_columns_are_partition_columns()
    -> datafusion_common::Result<()> {
        use futures::TryStreamExt;
        use object_store::ObjectStore;

        let store = Arc::new(InMemory::new());
        let (_, files) =
            write_range_to_parquet(None, spec::SaveMode::Append, &[], store.clone()).await?;
        assert_eq!(files.len(), 3, "{files:?}");
        // The write fails when it has rows, and it leaves the table as it was,
        // with its `_SUCCESS` file, also when the write overwrites.
        assert_eq!(files[0], "table/_SUCCESS");
        for (mode, expected) in [
            (spec::SaveMode::Append, files.clone()),
            (spec::SaveMode::Overwrite, files.clone()),
        ] {
            let result = write_range_to_parquet(None, mode, &["id"], store.clone()).await;
            assert!(
                matches!(&result, Err(e) if e.to_string().contains(
                    "Parquet write does not support data whose columns are all partition columns"
                )),
                "{result:?}"
            );
            let mut remaining: Vec<String> = store
                .list(None)
                .map_ok(|meta| meta.location.to_string())
                .try_collect()
                .await?;
            remaining.sort();
            assert_eq!(remaining, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn parquet_write_keeps_the_sort_of_the_query() -> datafusion_common::Result<()> {
        for mode in [spec::SaveMode::Append, spec::SaveMode::Overwrite] {
            let store = Arc::new(InMemory::new());
            let (display, files) = write_range_to_parquet(
                Some(spec::SortDirection::Descending),
                mode,
                &[],
                store.clone(),
            )
            .await?;
            assert!(display.contains("Sort"), "{display}");
            // The sorted rows are a single partition, which is written in order.
            assert_eq!(files.len(), 2, "{files:?} {display}");
            assert_eq!(files[0], "table/_SUCCESS");
            assert!(files[1].starts_with("table/part-00000-"), "{files:?}");
            let data = {
                use object_store::ObjectStoreExt;
                store
                    .get(&object_store::path::Path::from(files[1].as_str()))
                    .await?
                    .bytes()
                    .await?
            };
            let reader =
                datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                    data,
                )?
                .build()?;
            let mut values: Vec<i64> = vec![];
            for batch in reader {
                let batch = batch?;
                values.extend(batch.column(0).as_primitive::<Int64Type>().values().iter());
            }
            assert_eq!(values, (0..10).rev().collect::<Vec<i64>>());
        }
        Ok(())
    }

    #[tokio::test]
    async fn checkpoint_command_optimizer_coalesces_writer_before_commit()
    -> datafusion_common::Result<()> {
        let registry = Arc::new(RemoteCheckpointRegistry::new(
            Some("memory:///checkpoint".to_string()),
            "session".to_string(),
        ));
        let config = SessionConfig::new().with_extension(registry);
        let runtime_env = Arc::new(RuntimeEnv::default());
        let object_store_url =
            datafusion::execution::object_store::ObjectStoreUrl::parse("memory://")?;
        runtime_env.register_object_store(object_store_url.as_ref(), Arc::new(InMemory::new()));
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime_env)
            .with_default_features()
            .with_query_planner(new_query_planner())
            .build();
        let context = SessionContext::new_with_state(state);
        let command = spec::Plan::Command(spec::CommandPlan::new(
            spec::CommandNode::RemoteCheckpoint {
                relation_id: "relation".to_string(),
                input: Box::new(spec::QueryPlan::new(spec::QueryNode::Range(spec::Range {
                    start: Some(0),
                    end: 10,
                    step: 1,
                    num_partitions: Some(2),
                }))),
            },
        ));

        let physical = sail_plan::resolve_and_execute_plan(
            &context,
            Arc::new(PlanConfig::default()),
            command,
            None,
        )
        .await
        .map_err(|error| internal_datafusion_err!("{error}"))?;

        let commit = physical
            .downcast_ref::<RemoteCheckpointCommitExec>()
            .ok_or_else(|| internal_datafusion_err!("checkpoint command did not plan a commit"))?;
        let coalesce = commit
            .input()
            .downcast_ref::<CoalescePartitionsExec>()
            .ok_or_else(|| internal_datafusion_err!("checkpoint commit input is not coalesced"))?;
        assert!(coalesce.input().is::<RemoteCheckpointWriteExec>());
        Ok(())
    }

    #[tokio::test]
    async fn zero_column_checkpoint_scan_preserves_partition_rows() -> datafusion_common::Result<()>
    {
        let registry = Arc::new(RemoteCheckpointRegistry::new(
            Some("memory:///checkpoint".to_string()),
            "session".to_string(),
        ));
        registry.insert(sail_cache::remote_checkpoint::RemoteCheckpointDescriptor {
            relation_id: "zero-columns".to_string(),
            object_store_url: datafusion::execution::object_store::ObjectStoreUrl::parse(
                "memory://",
            )?,
            prefix: object_store::path::Path::from("checkpoint/session/zero-columns"),
            logical_schema: Arc::new(Schema::empty()),
            storage_schema: Arc::new(Schema::empty()),
            output_partitioning: Partitioning::RoundRobinBatch(2),
            output_ordering: None,
            partitions: vec![
                sail_cache::remote_checkpoint::RemoteCheckpointPartition {
                    partition: 0,
                    row_count: 2,
                    file: None,
                },
                sail_cache::remote_checkpoint::RemoteCheckpointPartition {
                    partition: 1,
                    row_count: 3,
                    file: None,
                },
            ],
        })?;
        let config = SessionConfig::new().with_extension(registry);
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_query_planner(new_query_planner())
            .build();
        let context = SessionContext::new_with_state(state);
        let logical = LogicalPlan::Extension(datafusion_expr::Extension {
            node: Arc::new(RemoteCheckpointRelationNode::try_new(
                "zero-columns".to_string(),
                Arc::new(Schema::empty()),
            )?),
        });
        let state = context.state();
        let physical = state
            .query_planner()
            .create_physical_plan(&logical, &state)
            .await?;

        assert!(physical.is::<DataSourceExec>());
        assert!(matches!(
            physical.output_partitioning(),
            Partitioning::RoundRobinBatch(2)
        ));
        let batches = collect(physical, context.task_ctx()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
        assert!(batches.iter().all(|batch| batch.num_columns() == 0));
        Ok(())
    }

    #[tokio::test]
    async fn checkpoint_scan_uses_data_source_properties() -> datafusion_common::Result<()> {
        let logical_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let storage_schema = checkpoint_storage_schema(&logical_schema);
        let storage_key = Arc::new(Column::new("_c0", 0)) as Arc<dyn PhysicalExpr>;
        let registry = Arc::new(RemoteCheckpointRegistry::new(
            Some("memory:///checkpoint".to_string()),
            "session".to_string(),
        ));
        registry.insert(sail_cache::remote_checkpoint::RemoteCheckpointDescriptor {
            relation_id: "relation".to_string(),
            object_store_url: datafusion::execution::object_store::ObjectStoreUrl::parse(
                "memory://",
            )?,
            prefix: object_store::path::Path::from("checkpoint/session/relation"),
            logical_schema: Arc::clone(&logical_schema),
            storage_schema,
            output_partitioning: Partitioning::Hash(vec![Arc::clone(&storage_key)], 2),
            output_ordering: LexOrdering::new([PhysicalSortExpr::new_default(storage_key)]),
            partitions: (0..2)
                .map(
                    |partition| sail_cache::remote_checkpoint::RemoteCheckpointPartition {
                        partition,
                        row_count: 0,
                        file: None,
                    },
                )
                .collect(),
        })?;
        let config = SessionConfig::new().with_extension(registry);
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_query_planner(new_query_planner())
            .build();
        let context = SessionContext::new_with_state(state);
        let logical = LogicalPlan::Extension(datafusion_expr::Extension {
            node: Arc::new(RemoteCheckpointRelationNode::try_new(
                "relation".to_string(),
                logical_schema,
            )?),
        });
        let state = context.state();
        let physical = state
            .query_planner()
            .create_physical_plan(&logical, &state)
            .await?;

        assert!(physical.is::<DataSourceExec>());
        let Partitioning::Hash(expressions, 2) = physical.output_partitioning() else {
            return internal_err!("checkpoint scan lost its hash partitioning");
        };
        let partition_column = expressions[0]
            .downcast_ref::<Column>()
            .ok_or_else(|| internal_datafusion_err!("checkpoint hash key is not a column"))?;
        assert_eq!(partition_column.name(), "id");
        assert_eq!(partition_column.index(), 0);
        let ordering = physical
            .output_ordering()
            .ok_or_else(|| internal_datafusion_err!("checkpoint scan lost its ordering"))?;
        let ordering_column = ordering[0]
            .expr
            .downcast_ref::<Column>()
            .ok_or_else(|| internal_datafusion_err!("checkpoint ordering key is not a column"))?;
        assert_eq!(ordering_column.name(), "id");
        assert_eq!(ordering_column.index(), 0);

        let projected_logical = LogicalPlanBuilder::from(logical)
            .project(vec![col("id").alias("key")])?
            .build()?;
        let projected = state
            .query_planner()
            .create_physical_plan(&projected_logical, &state)
            .await?;
        let Partitioning::Hash(expressions, 2) = projected.output_partitioning() else {
            return internal_err!("checkpoint projection lost its hash partitioning");
        };
        let partition_column = expressions[0]
            .downcast_ref::<Column>()
            .ok_or_else(|| internal_datafusion_err!("projected hash key is not a column"))?;
        assert_eq!(partition_column.name(), "key");
        assert_eq!(partition_column.index(), 0);
        Ok(())
    }

    fn plan_partitioning(
        input: &dyn ExecutionPlan,
        schema: &Arc<Schema>,
        num_partitions: Option<usize>,
        kind: ExplicitRepartitionKind,
    ) -> datafusion_common::Result<Partitioning> {
        let planner = DefaultPhysicalPlanner::with_extension_planners(vec![]);
        let session_state = SessionContext::new().state();
        let planning_ctx = PhysicalPlanningContext::default();
        let df_schema = schema.as_ref().clone().to_dfschema()?;

        plan_explicit_partitioning(
            &planner,
            &df_schema,
            input,
            num_partitions,
            &kind,
            &session_state,
            &planning_ctx,
        )
    }

    #[test]
    fn test_plan_explicit_partitioning_returns_round_robin_without_expressions() {
        let schema = schema();
        let input = EmptyExec::new(Arc::clone(&schema));

        let partitioning = plan_partitioning(
            &input,
            &schema,
            Some(3),
            ExplicitRepartitionKind::RoundRobin,
        )
        .unwrap();

        assert_eq!(partitioning, Partitioning::RoundRobinBatch(3));
    }

    #[test]
    fn test_plan_explicit_partitioning_returns_single_round_robin_without_expressions() {
        let schema = schema();
        let input = EmptyExec::new(Arc::clone(&schema));

        let partitioning = plan_partitioning(
            &input,
            &schema,
            Some(1),
            ExplicitRepartitionKind::RoundRobin,
        )
        .unwrap();

        assert_eq!(partitioning, Partitioning::RoundRobinBatch(1));
    }

    #[test]
    fn test_plan_explicit_partitioning_returns_error_for_zero_partitions() {
        let schema = schema();
        let input = EmptyExec::new(Arc::clone(&schema));

        let error = plan_partitioning(
            &input,
            &schema,
            Some(0),
            ExplicitRepartitionKind::RoundRobin,
        )
        .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("number of explicit partitions cannot be zero")
        );
    }

    #[test]
    fn test_plan_explicit_partitioning_returns_error_without_partition_count() {
        let schema = schema();
        let input = EmptyExec::new(Arc::clone(&schema));

        let error = plan_partitioning(&input, &schema, None, ExplicitRepartitionKind::RoundRobin)
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("explicit round-robin repartition requires a target partition count")
        );
    }

    #[test]
    fn test_plan_explicit_partitioning_returns_hash_for_single_partition_with_expressions() {
        let schema = schema();
        let input = EmptyExec::new(Arc::clone(&schema));
        let expressions = vec![col("id")];

        let partitioning = plan_partitioning(
            &input,
            &schema,
            Some(1),
            ExplicitRepartitionKind::Hash(expressions),
        )
        .unwrap();

        match partitioning {
            Partitioning::Hash(expressions, 1) => assert_eq!(expressions.len(), 1),
            other => panic!("expected hash partitioning, got {other:?}"),
        }
    }

    /// Plans `repartitionByRange(num_partitions, k)` over keys in two input partitions.
    /// The session has no job service, so planning cannot run a job.
    async fn range_repartition_plan(
        keys: Vec<i64>,
        num_partitions: usize,
        sample_size_per_partition: i32,
    ) -> datafusion_common::Result<(Arc<dyn ExecutionPlan>, SessionState)> {
        range_repartition_plan_with_sorts(
            keys,
            vec![col("k").sort(true, true)],
            num_partitions,
            sample_size_per_partition,
        )
        .await
    }

    /// Optimizes and plans `repartitionByRange` with the given sort keys over column `k`.
    async fn range_repartition_plan_with_sorts(
        keys: Vec<i64>,
        sorts: Vec<SortExpr>,
        num_partitions: usize,
        sample_size_per_partition: i32,
    ) -> datafusion_common::Result<(Arc<dyn ExecutionPlan>, SessionState)> {
        let plan = range_repartition_node(
            key_scan(keys)?,
            sorts,
            num_partitions,
            sample_size_per_partition,
        );
        let state = range_repartition_state();
        let physical = state.create_physical_plan(&plan).await?;
        Ok((physical, state))
    }

    /// Scans column `k` with the keys in two input partitions.
    fn key_scan(keys: Vec<i64>) -> datafusion_common::Result<LogicalPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let (left, right) = keys.split_at(keys.len() / 2);
        let partitions = [left, right]
            .into_iter()
            .map(|keys| {
                let array = Arc::new(Int64Array::from(keys.to_vec()));
                Ok(vec![RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![array],
                )?])
            })
            .collect::<datafusion_common::Result<Vec<_>>>()?;
        LogicalPlanBuilder::scan(
            "t",
            provider_as_source(Arc::new(MemTable::try_new(schema, partitions)?)),
            None,
        )?
        .build()
    }

    fn range_repartition_node(
        input: LogicalPlan,
        sorts: Vec<SortExpr>,
        num_partitions: usize,
        sample_size_per_partition: i32,
    ) -> LogicalPlan {
        LogicalPlan::Extension(datafusion_expr::Extension {
            node: Arc::new(ExplicitRepartitionNode::new(
                Arc::new(input),
                Some(num_partitions),
                ExplicitRepartitionKind::Range {
                    sorts,
                    sample_size_per_partition,
                },
            )),
        })
    }

    fn range_repartition_state() -> SessionState {
        SessionStateBuilder::new()
            .with_config(SessionConfig::new())
            .with_default_features()
            .with_query_planner(new_query_planner())
            .build()
    }

    #[tokio::test]
    async fn nested_range_repartitions_sample_each_input_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // The key goes through a function that counts the rows it computes.
        let rows = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&rows);
        let count_rows = create_udf(
            "count_rows",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Immutable,
            Arc::new(move |args: &[ColumnarValue]| {
                if let ColumnarValue::Array(array) = &args[0] {
                    counter.fetch_add(array.len(), Ordering::Relaxed);
                }
                Ok(args[0].clone())
            }),
        );
        let input = LogicalPlanBuilder::from(key_scan((0..12).collect()).unwrap())
            .project(vec![count_rows.call(vec![col("k")]).alias("k")])
            .unwrap()
            .build()
            .unwrap();
        let inner = range_repartition_node(input, vec![col("k").sort(true, true)], 3, 100);
        let outer = range_repartition_node(inner, vec![col("k").sort(false, false)], 2, 100);
        let state = range_repartition_state();
        let plan = state.create_physical_plan(&outer).await.unwrap();

        assert_eq!(
            partition_keys(plan, &state).await.unwrap(),
            vec![(6..12).collect::<Vec<_>>(), (0..6).collect()]
        );
        // The inner sample, the inner repartitioning, and the outer sample each compute
        // the input once. The outer sample reuses the split points of the inner sample.
        assert_eq!(rows.load(Ordering::Relaxed), 36);
    }

    /// Runs the plan and returns the sorted keys of each output partition.
    async fn partition_keys(
        plan: Arc<dyn ExecutionPlan>,
        state: &SessionState,
    ) -> datafusion_common::Result<Vec<Vec<i64>>> {
        let partitions = collect_partitioned(plan, state.task_ctx()).await?;
        Ok(partitions
            .iter()
            .map(|batches| {
                let mut keys = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_primitive::<Int64Type>()
                            .values()
                            .to_vec()
                    })
                    .collect::<Vec<_>>();
                keys.sort_unstable();
                keys
            })
            .collect())
    }

    #[tokio::test]
    async fn range_repartition_treats_keys_equal_after_simplification_as_one_key() {
        // The resolver removes repeated keys before optimization, so the planner gets
        // two equal keys when a rule makes them equal, as simplifying `k + 0` to `k` does.
        // The first sort order counts, so the descending order of the repeat is ignored.
        let sorts = vec![col("k").sort(true, true), col("k").sort(false, false)];
        let (plan, state) =
            range_repartition_plan_with_sorts((0..12).rev().collect(), sorts, 3, 100)
                .await
                .unwrap();
        let explain = displayable(plan.as_ref()).indent(true).to_string();
        assert!(explain.contains("ordering=[k@0 ASC]"), "{explain}");
        assert_eq!(
            partition_keys(plan, &state).await.unwrap(),
            vec![vec![0, 1, 2, 3], vec![4, 5, 6, 7], vec![8, 9, 10, 11]]
        );
    }

    /// Runs the plan and returns the sorted keys of each output partition.
    async fn range_repartition_output(
        keys: Vec<i64>,
        num_partitions: usize,
    ) -> datafusion_common::Result<Vec<Vec<i64>>> {
        let (plan, state) = range_repartition_plan(keys, num_partitions, 100).await?;
        partition_keys(plan, &state).await
    }

    #[tokio::test]
    async fn range_repartition_samples_when_the_plan_runs() {
        let (plan, _) = range_repartition_plan((0..12).collect(), 3, 100)
            .await
            .unwrap();
        let explain = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            explain.contains(
                "RangeRepartitionExec: ordering=[k@0 ASC], partitions=3, split_points=sampled at execution"
            ),
            "{explain}"
        );
    }

    #[tokio::test]
    async fn range_repartition_splits_rows_by_the_sample() {
        // Spark bounds for 0..12 in 3 partitions are 3 and 7: rows up to 3 go to the
        // first partition and rows up to 7 to the second.
        let partitions = range_repartition_output((0..12).rev().collect(), 3)
            .await
            .unwrap();
        assert_eq!(
            partitions,
            vec![vec![0, 1, 2, 3], vec![4, 5, 6, 7], vec![8, 9, 10, 11]]
        );
    }

    #[tokio::test]
    async fn range_repartition_with_fewer_keys_than_partitions_leaves_partitions_empty() {
        let partitions = range_repartition_output(vec![1, 1, 2, 2, 3, 3], 5)
            .await
            .unwrap();
        assert_eq!(
            partitions,
            vec![vec![1, 1], vec![2, 2], vec![3, 3], vec![], vec![]]
        );
    }

    #[tokio::test]
    async fn range_repartition_of_empty_input_returns_empty_partitions() {
        let partitions = range_repartition_output(vec![], 4).await.unwrap();
        assert_eq!(partitions, vec![Vec::<i64>::new(); 4]);
    }

    #[tokio::test]
    async fn range_repartition_into_one_partition_does_not_sample() {
        // The sample size is checked only when Sail samples, as in Spark.
        let (plan, _) = range_repartition_plan((0..12).collect(), 1, 0)
            .await
            .unwrap();
        let mut sampled = false;
        plan.apply(|plan| {
            sampled |= plan.is::<RangeRepartitionExec>();
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert!(!sampled);
        assert_eq!(plan.output_partitioning().partition_count(), 1);
    }

    #[tokio::test]
    async fn range_repartition_rejects_a_non_positive_sample_size() {
        let error = range_repartition_plan((0..12).collect(), 3, 0)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(
            "requirement failed: Sample points per partition must be greater than 0 but found 0"
        ));
    }

    #[test]
    fn test_plan_explicit_partitioning_returns_hash_for_expressions() {
        let schema = schema();
        let input = EmptyExec::new(Arc::clone(&schema));
        let expressions = vec![col("id")];

        let partitioning = plan_partitioning(
            &input,
            &schema,
            Some(3),
            ExplicitRepartitionKind::Hash(expressions),
        )
        .unwrap();

        match partitioning {
            Partitioning::Hash(expressions, 3) => assert_eq!(expressions.len(), 1),
            other => panic!("expected hash partitioning, got {other:?}"),
        }
    }

    #[test]
    fn test_plan_explicit_partitioning_requires_a_count_for_hash() {
        // The resolver uses `spark.sql.shuffle.partitions` when the count is omitted.
        let schema = schema();
        let input = RepartitionExec::try_new(
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            Partitioning::RoundRobinBatch(4),
        )
        .unwrap();
        let expressions = vec![col("id")];

        let result = plan_partitioning(
            &input,
            &schema,
            None,
            ExplicitRepartitionKind::Hash(expressions),
        );

        assert!(result.is_err(), "expected an error, got {result:?}");
    }

    #[test]
    fn test_plan_explicit_partitioning_caps_coalesce_to_input_partition_count() {
        let schema = schema();
        let input = RepartitionExec::try_new(
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            Partitioning::RoundRobinBatch(2),
        )
        .unwrap();

        let partitioning =
            plan_partitioning(&input, &schema, Some(4), ExplicitRepartitionKind::Coalesce).unwrap();

        assert!(matches!(partitioning, Partitioning::UnknownPartitioning(2)));
    }
}
