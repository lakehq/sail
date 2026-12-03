// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::fmt::Formatter;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::coop::cooperative;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet, SpillMetrics};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::{NullEquality, Result, Statistics, internal_datafusion_err, internal_err};
use futures::{StreamExt, TryStreamExt};

use crate::range_repartition::{apply_with_samples, transform_up_with_samples};
use crate::shared_cte::tee::{Tee, TeeReader};

pub mod blocking;
mod tee;

/// The output of a shared CTE, which is produced once and read by every reference.
///
/// Each partition of the output is a [`Tee`]: it is produced when a reference asks for
/// rows that no reference has read yet, and the rows are kept until every reference has
/// read them, since references that are inputs of the same operator (e.g. a self join)
/// are not read at the same pace. The output is released when the plan that contains
/// the references has returned its output.
pub struct SharedCte {
    id: usize,
    name: String,
    /// The partitioning of the output, which the references report as their own.
    partitioning: Partitioning,
    /// The plan of the CTE when the references were planned, if it is known.
    plan: Option<Arc<dyn ExecutionPlan>>,
    /// Whether the partitions of the CTE were explicitly defined by the query.
    has_query_partitions: bool,
    state: Mutex<SharedCteState>,
}

#[derive(Default)]
struct SharedCteState {
    producer: Option<SharedCteProducer>,
    /// The partitions of the output.
    output: Option<Arc<Vec<Arc<Tee>>>>,
}

#[derive(Clone)]
struct SharedCteProducer {
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    metrics: SpillMetrics,
    /// The number of references, each of which reads every partition of the output.
    references: usize,
    /// Whether a reference is in the build side of a nested loop join, which the join can
    /// execute again.
    rereadable: bool,
}

impl std::fmt::Debug for SharedCte {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedCte")
            .field("id", &self.id)
            .field("name", &self.name)
            .finish()
    }
}

impl SharedCte {
    /// Creates the shared CTE with an identifier that is unique in its plan, and with
    /// the partitioning of the plan that produces it.
    pub fn new(id: usize, name: String, partitioning: Partitioning) -> Self {
        Self {
            id,
            name,
            partitioning,
            plan: None,
            has_query_partitions: false,
            state: Mutex::new(SharedCteState::default()),
        }
    }

    /// Returns the shared CTE with the plan that its references stand for.
    pub fn with_plan(mut self, plan: Arc<dyn ExecutionPlan>) -> Self {
        self.has_query_partitions |= crate::writer_input::has_query_partitions(&plan);
        self.plan = Some(plan);
        self
    }

    /// Sets whether the partitions of the CTE were explicitly defined by the query.
    pub fn with_query_partitions(mut self, has_query_partitions: bool) -> Self {
        self.has_query_partitions = has_query_partitions;
        self
    }

    pub fn partitioning(&self) -> &Partitioning {
        &self.partitioning
    }

    pub fn plan(&self) -> Option<&Arc<dyn ExecutionPlan>> {
        self.plan.as_ref()
    }

    pub fn has_query_partitions(&self) -> bool {
        self.has_query_partitions
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn state(&self) -> Result<std::sync::MutexGuard<'_, SharedCteState>> {
        self.state
            .lock()
            .map_err(|_| internal_datafusion_err!("shared CTE state is poisoned"))
    }

    /// Sets the plan that produces the output for the given number of references. The
    /// plan is repartitioned if it does not have the partitioning of the shared CTE
    /// anymore, since each partition of a reference is a partition of the output.
    fn produce(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        context: &Arc<TaskContext>,
        metrics: &ExecutionPlanMetricsSet,
        references: usize,
        rereadable: bool,
    ) -> Result<()> {
        let mut state = self.state()?;
        if state.producer.is_none() {
            // The comparison is by name, since unknown columns are not equal to themselves.
            let partitioning = plan.output_partitioning();
            let plan = if partitioning.to_string() == self.partitioning.to_string() {
                Arc::clone(plan)
            } else {
                // The references only report a partitioning by columns.
                let partitions = self.partitioning.partition_count();
                let partitioning = match &self.partitioning {
                    Partitioning::Hash(keys, _) if keys.iter().all(|key| key.is::<Column>()) => {
                        self.partitioning.clone()
                    }
                    _ => Partitioning::RoundRobinBatch(partitions),
                };
                Arc::new(RepartitionExec::try_new(Arc::clone(plan), partitioning)?)
            };
            state.producer = Some(SharedCteProducer {
                plan,
                context: Arc::clone(context),
                metrics: SpillMetrics::new(metrics, self.id),
                references,
                rereadable,
            });
        }
        Ok(())
    }

    /// Returns the partitions of the output, which are produced when they are read.
    fn output(&self) -> Result<Arc<Vec<Arc<Tee>>>> {
        let mut state = self.state()?;
        if let Some(output) = &state.output {
            return Ok(Arc::clone(output));
        }
        let Some(producer) = state.producer.clone() else {
            return internal_err!("shared CTE {}#{} has no producer", self.name, self.id);
        };
        let SharedCteProducer {
            plan,
            context,
            metrics,
            references,
            rereadable,
        } = producer;
        // A nested loop join executes its build side again only to spill it after the
        // memory pool refuses to keep it in memory.
        let runtime = context.runtime_env();
        let keep_all = rereadable
            && matches!(runtime.memory_pool.memory_limit(), MemoryLimit::Finite(_))
            && runtime.disk_manager.tmp_files_enabled();
        let yield_for_sibling_dynamic_filters =
            references > 1 && plan_contains_dynamic_filter(&plan)?;
        let output = (0..plan.output_partitioning().partition_count())
            .map(|partition| {
                let source = {
                    let plan = Arc::clone(&plan);
                    let context = Arc::clone(&context);
                    Box::new(move || -> Result<SendableRecordBatchStream> {
                        if !yield_for_sibling_dynamic_filters {
                            return plan.execute(partition, context);
                        }
                        let schema = plan.schema();
                        let stream = futures::stream::once(async move {
                            // Yield once before opening the CTE producer stream so concurrently
                            // spawned sibling consumer tasks (e.g. UnionExec / CoalescePartitionsExec)
                            // can poll their HashJoin build sides and populate all branches of a
                            // `(DF_1 OR DF_2 ...)` disjunction before the CTE scan opens files,
                            // without risking deadlock if any consumer is polled sequentially.
                            tokio::task::yield_now().await;
                            plan.execute(partition, context)
                        })
                        .try_flatten();
                        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
                    }) as _
                };
                Arc::new(Tee::new(
                    format!("SharedCteExec[{}#{}][{partition}]", self.name, self.id),
                    plan.schema(),
                    source,
                    references,
                    keep_all,
                    &context,
                    metrics.clone(),
                ))
            })
            .collect::<Vec<_>>();
        let output = Arc::new(output);
        state.output = Some(Arc::clone(&output));
        Ok(output)
    }

    /// The number of batches that the output keeps for its readers, or `None` if there
    /// is no output.
    #[cfg(test)]
    pub(crate) fn kept(&self) -> Option<usize> {
        self.state()
            .ok()
            .and_then(|state| state.output.clone())
            .map(|output| output.iter().map(|tee| tee.kept().0).sum())
    }

    /// Releases the output and stops producing it. The output is produced again if it
    /// is read after that.
    fn release(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.output = None;
        }
    }
}

/// Returns the identifiers of the shared CTEs that the plan may read again from the
/// beginning: a nested loop join executes its build side again to spill it, after the
/// memory pool refuses to keep it in memory.
pub fn ctes_read_again(plan: &Arc<dyn ExecutionPlan>) -> HashSet<usize> {
    let mut ids = HashSet::new();
    // The closures never fail.
    let _ = plan.apply(|plan| {
        if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
            let _ = join.left().apply(|plan| {
                if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
                    ids.insert(scan.cte.id());
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ids
}

/// The rows of a shared CTE that a reference reads when the optimizer copies the keys of
/// a filtered join input to the reference: the rows whose values in the columns are
/// equal to those of a row of the keys. The join that has the keys remains above the
/// reference, so the reference can read more rows of the CTE, but it needs no others.
#[derive(Debug, Clone)]
pub struct SharedCteRestriction {
    /// The plan that returns the keys.
    pub keys: Arc<dyn ExecutionPlan>,
    /// The columns of the shared CTE that are compared with the columns of the keys.
    pub columns: Vec<usize>,
    pub null_equality: NullEquality,
}

/// Returns the restrictions of each reference of the shared CTEs whose references in the
/// plans are all restricted (see [`SharedCteScanExec::with_restriction`]), by the
/// identifier of the CTE. No reference of such a CTE needs all its rows, so a shared
/// evaluation computes more rows than the references need unless the plan of the CTE
/// is restricted to the keys of all the references.
pub fn shared_cte_restrictions<'a>(
    plans: impl IntoIterator<Item = &'a Arc<dyn ExecutionPlan>>,
) -> HashMap<usize, Vec<Vec<SharedCteRestriction>>> {
    let mut restrictions: HashMap<usize, Option<Vec<Vec<SharedCteRestriction>>>> = HashMap::new();
    for plan in plans {
        // The closure never fails.
        let _ = plan.apply(|plan| {
            if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
                let references = restrictions.entry(scan.cte.id()).or_insert(Some(vec![]));
                match references {
                    Some(references) if !scan.restrictions.is_empty() => {
                        references.push(scan.restrictions.clone())
                    }
                    _ => *references = None,
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }
    restrictions
        .into_iter()
        .filter_map(|(id, references)| Some((id, references?)))
        .collect()
}

/// Releases the outputs of the shared CTEs of a plan when every partition of the plan
/// is read or dropped.
struct SharedCteOutputGuard {
    ctes: Vec<Arc<SharedCte>>,
    /// The number of partitions of the plan that are read or dropped.
    finished: Arc<AtomicUsize>,
    partitions: usize,
}

impl Drop for SharedCteOutputGuard {
    fn drop(&mut self) {
        if self.finished.fetch_add(1, Ordering::SeqCst) + 1 >= self.partitions {
            self.finished.store(0, Ordering::SeqCst);
            for cte in &self.ctes {
                cte.release();
            }
        }
    }
}

/// Produces the output of shared CTEs for the references in its input and in the
/// CTEs themselves, and returns the output of its input.
///
/// The first child is the input and the other children are the plans of the shared
/// CTEs, where a CTE can refer to the CTEs before it. A CTE is executed when one of
/// its references is first read.
#[derive(Debug)]
pub struct SharedCteExec {
    input: Arc<dyn ExecutionPlan>,
    ctes: Vec<(Arc<SharedCte>, Arc<dyn ExecutionPlan>)>,
    /// The number of references of each CTE in the input and in the CTEs, which are
    /// numbered by [`SharedCteScanExec::with_reference`].
    references: Vec<usize>,
    /// Whether each CTE is read in the build side of a nested loop join.
    rereadable: Vec<bool>,
    /// The number of partitions of the output that are read or dropped.
    finished: Arc<AtomicUsize>,
    metrics: ExecutionPlanMetricsSet,
    properties: Arc<PlanProperties>,
}

impl SharedCteExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        ctes: Vec<(Arc<SharedCte>, Arc<dyn ExecutionPlan>)>,
    ) -> Self {
        let properties = Arc::new(input.properties().as_ref().clone());
        let references = ctes
            .iter()
            .map(|(cte, _)| {
                let mut count = 0;
                for plan in std::iter::once(&input).chain(ctes.iter().map(|(_, plan)| plan)) {
                    // The closure never fails. The samples of range repartitionings read
                    // the CTEs too.
                    let _ = apply_with_samples(plan, &mut |plan| {
                        if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>()
                            && Arc::ptr_eq(&scan.cte, cte)
                        {
                            count = count.max(scan.reference + 1);
                        }
                        Ok(())
                    });
                }
                count
            })
            .collect();
        let read_again = std::iter::once(&input)
            .chain(ctes.iter().map(|(_, plan)| plan))
            .flat_map(ctes_read_again)
            .collect::<HashSet<_>>();
        let rereadable = ctes
            .iter()
            .map(|(cte, _)| read_again.contains(&cte.id()))
            .collect();
        Self {
            input,
            ctes,
            references,
            rereadable,
            finished: Arc::new(AtomicUsize::new(0)),
            metrics: ExecutionPlanMetricsSet::new(),
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn ctes(&self) -> &[(Arc<SharedCte>, Arc<dyn ExecutionPlan>)] {
        &self.ctes
    }

    /// Sets the plans that produce the shared CTEs, which is done when the node is
    /// executed, or before that if a reference is read before the plan is executed (see
    /// [`crate::range_repartition::resolve_range_partitions`]).
    pub fn produce(&self, context: &Arc<TaskContext>) -> Result<()> {
        for (((cte, plan), references), rereadable) in
            self.ctes.iter().zip(&self.references).zip(&self.rereadable)
        {
            cte.produce(plan, context, &self.metrics, *references, *rereadable)?;
        }
        Ok(())
    }
}

impl DisplayAs for SharedCteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "SharedCteExec: ctes=[")?;
        for (i, (cte, _)) in self.ctes.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}#{}", cte.name, cte.id)?;
        }
        write!(f, "]")
    }
}

impl ExecutionPlan for SharedCteExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        let mut order = vec![false; self.ctes.len() + 1];
        order[0] = true;
        order
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.ctes.len() + 1]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        std::iter::once(&self.input)
            .chain(self.ctes.iter().map(|(_, plan)| plan))
            .collect()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != self.ctes.len() + 1 {
            return internal_err!("{} requires {} children", self.name(), self.ctes.len() + 1);
        }
        let mut children = children.into_iter();
        let Some(input) = children.next() else {
            return internal_err!("{} requires an input", self.name());
        };
        let ctes = self
            .ctes
            .iter()
            .zip(children)
            .map(|((cte, _), plan)| (Arc::clone(cte), plan))
            .collect();
        Ok(Arc::new(Self::new(input, ctes)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.produce(&context)?;
        let guard = SharedCteOutputGuard {
            ctes: self.ctes.iter().map(|(cte, _)| Arc::clone(cte)).collect(),
            finished: Arc::clone(&self.finished),
            partitions: self.properties.output_partitioning().partition_count(),
        };
        let stream = self.input.execute(partition, context)?.map(move |batch| {
            let _ = &guard;
            batch
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        match input_stats.first() {
            Some(statistics) => Ok(Arc::clone(statistics)),
            None => Ok(Arc::new(Statistics::new_unknown(&self.schema()))),
        }
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<datafusion::physical_plan::filter_pushdown::FilterDescription> {
        use datafusion::physical_plan::filter_pushdown::{
            ChildFilterDescription, FilterDescription,
        };

        let mut desc = FilterDescription::new().with_child(ChildFilterDescription::from_child(
            &parent_filters,
            &self.input,
        )?);
        for _ in &self.ctes {
            desc = desc.with_child(ChildFilterDescription::all_unsupported(&parent_filters));
        }
        Ok(desc)
    }

    fn handle_child_pushdown_result(
        &self,
        phase: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase,
        child_pushdown_result: datafusion::physical_plan::filter_pushdown::ChildPushdownResult,
        config: &datafusion::config::ConfigOptions,
    ) -> Result<
        datafusion::physical_plan::filter_pushdown::FilterPushdownPropagation<
            Arc<dyn ExecutionPlan>,
        >,
    > {
        use datafusion::physical_plan::filter_pushdown::{
            FilterPushdownPhase, FilterPushdownPropagation,
        };

        let mut result = FilterPushdownPropagation::if_any(child_pushdown_result);
        if phase == FilterPushdownPhase::Post
            && let Some(updated) = propagate_consumer_filters_to_ctes(self, config, phase)?
        {
            result = result.with_updated_node(updated);
        }
        Ok(result)
    }
}

/// Reads the output of a shared CTE for one reference.
#[derive(Debug, Clone)]
pub struct SharedCteScanExec {
    cte: Arc<SharedCte>,
    /// The number of the reference among the references of the shared CTE.
    reference: usize,
    /// The columns of the shared CTE that the reference reads, or `None` for all columns.
    projection: Option<Vec<usize>>,
    /// Consumer-local predicate intercepted at this reference when not fully pushed into the CTE.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// The restrictions of the rows that the reference reads, which the optimizer applies
    /// only inside the plan of the CTE, when that plan is in the place of the reference.
    restrictions: Vec<SharedCteRestriction>,
    /// The statistics of the output of all partitions.
    statistics: Arc<Statistics>,
    properties: Arc<PlanProperties>,
}

impl SharedCteScanExec {
    /// Creates the plan for a reference to a shared CTE. The reference has the given
    /// output schema and reads the given columns of the CTE, which has the given number
    /// of partitions and statistics.
    pub fn new(
        cte: Arc<SharedCte>,
        schema: SchemaRef,
        statistics: &Statistics,
        projection: Option<Vec<usize>>,
    ) -> Self {
        let partitioning = cte.partitioning();
        // Each partition of the reference is a partition of the CTE, so the rows are
        // partitioned by the same columns if the reference reads them.
        let partitions = partitioning.partition_count();
        let partitioning = match partitioning {
            Partitioning::Hash(keys, _) => keys
                .iter()
                .map(|key| {
                    let index = key.downcast_ref::<Column>()?.index();
                    let position = match &projection {
                        Some(projection) => projection.iter().position(|&x| x == index)?,
                        None => index,
                    };
                    let name = schema.fields().get(position)?.name();
                    Some(Arc::new(Column::new(name, position)) as Arc<dyn PhysicalExpr>)
                })
                .collect::<Option<Vec<_>>>()
                .map(|keys| Partitioning::Hash(keys, partitions)),
            _ => None,
        }
        .unwrap_or(Partitioning::UnknownPartitioning(partitions));
        let output = project_statistics(statistics, projection.as_deref(), &schema);
        // A reader of kept batches is always ready, so the scan consumes the scheduling
        // budget of its task, as the other leaves do.
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(schema),
                partitioning,
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Self {
            cte,
            reference: 0,
            statistics: Arc::new(output),
            projection,
            predicate: None,
            restrictions: vec![],
            properties,
        }
    }

    pub fn cte(&self) -> &Arc<SharedCte> {
        &self.cte
    }

    pub fn predicate(&self) -> Option<&Arc<dyn PhysicalExpr>> {
        self.predicate.as_ref()
    }

    pub fn with_predicate(&self, predicate: Option<Arc<dyn PhysicalExpr>>) -> Self {
        Self {
            predicate,
            ..self.clone()
        }
    }

    /// Returns the reference with the given number among the references of the shared
    /// CTE, which are numbered from zero in the plan that produces the shared CTE.
    pub fn with_reference(&self, reference: usize) -> Self {
        Self {
            reference,
            ..self.clone()
        }
    }

    pub fn projection(&self) -> Option<&[usize]> {
        self.projection.as_deref()
    }

    /// Finishes the reader of the reference in every partition without reading it, so
    /// that the shared CTE keeps no rows for it.
    pub fn skip(&self) -> Result<()> {
        for tee in self.cte.output()?.iter() {
            drop(tee.reader(self.reference)?);
        }
        Ok(())
    }

    /// Returns the plan that takes the place of the reference when each reference
    /// evaluates the CTE itself (see [`share_ctes`]), if the plan of the CTE is known.
    /// This is the plan that the CTE was first planned with, also after its plan is
    /// replaced by one that is restricted to the keys of its references.
    pub fn inlined(&self) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        self.cte
            .plan
            .as_ref()
            .map(|plan| {
                let projected = project(Arc::clone(plan), self.projection())?;
                filter_plan(projected, self.predicate())
            })
            .transpose()
    }

    /// Returns the reference that reads only the rows of the given restriction, and of
    /// the restrictions that it has (see [`shared_cte_restrictions`]).
    pub fn with_restriction(&self, restriction: SharedCteRestriction) -> Self {
        let mut restrictions = self.restrictions.clone();
        restrictions.push(restriction);
        Self {
            restrictions,
            ..self.clone()
        }
    }
}

impl DisplayAs for SharedCteScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "SharedCteScanExec: cte={}#{}",
            self.cte.name, self.cte.id
        )?;
        if let Some(projection) = &self.projection {
            write!(f, ", projection={projection:?}")?;
        }
        if let Some(predicate) = &self.predicate {
            write!(f, ", predicate={predicate}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for SharedCteScanExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(self.predicate.iter(), f)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("{} should have no children", self.name());
        }
        Ok(self)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(match args.partition() {
            Some(_) => Arc::new(Statistics::new_unknown(&self.schema())),
            None => Arc::clone(&self.statistics),
        })
    }

    fn handle_child_pushdown_result(
        &self,
        phase: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase,
        child_pushdown_result: datafusion::physical_plan::filter_pushdown::ChildPushdownResult,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<
        datafusion::physical_plan::filter_pushdown::FilterPushdownPropagation<
            Arc<dyn ExecutionPlan>,
        >,
    > {
        use datafusion::physical_expr::conjunction;
        use datafusion::physical_plan::filter_pushdown::{
            FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
        };
        use sail_common_datafusion::input_file::expression_references_input_file_metadata;

        use crate::filter_pushdown::is_volatile_expr;

        if phase != FilterPushdownPhase::Post {
            return Ok(FilterPushdownPropagation::all_unsupported(
                child_pushdown_result,
            ));
        }

        let mut results = Vec::with_capacity(child_pushdown_result.parent_filters.len());
        let mut accepted = Vec::new();
        for f in child_pushdown_result.parent_filters {
            if !is_volatile_expr(&f.filter) && !expression_references_input_file_metadata(&f.filter)
            {
                accepted.push(f.filter);
                results.push(PushedDown::Yes);
            } else {
                results.push(PushedDown::No);
            }
        }
        if accepted.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                results,
            ));
        }

        let combined = match &self.predicate {
            Some(existing) => conjunction(std::iter::once(Arc::clone(existing)).chain(accepted)),
            None => conjunction(accepted),
        };
        let updated = Arc::new(self.with_predicate(Some(combined)));
        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(results)
                .with_updated_node(updated),
        )
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let partitions = self.properties.output_partitioning().partition_count();
        if partition >= partitions {
            return internal_err!(
                "{}: partition index {} out of range ({})",
                self.name(),
                partition,
                partitions
            );
        }
        let output = self.cte.output()?;
        let Some(tee) = output.get(partition) else {
            return internal_err!(
                "{}: partition {partition} of the shared CTE is not produced",
                self.name()
            );
        };
        let reader: TeeReader = tee.reader(self.reference)?;
        let projection = self.projection.clone();
        let predicate = self.predicate.clone();
        let schema = self.schema();
        let stream = reader.filter_map(move |batch| {
            let result = (|| -> Result<Option<RecordBatch>> {
                let batch = batch?;
                let columns = match &projection {
                    Some(projection) => projection
                        .iter()
                        .map(|&index| Arc::clone(batch.column(index)))
                        .collect(),
                    None => batch.columns().to_vec(),
                };
                // The reference declares the schema of the CTE definition.
                let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                let projected =
                    RecordBatch::try_new_with_options(Arc::clone(&schema), columns, &options)?;
                let Some(predicate) = &predicate else {
                    return Ok(Some(projected));
                };
                if projected.num_rows() == 0 {
                    return Ok(Some(projected));
                }
                let evaluated = predicate
                    .evaluate(&projected)?
                    .into_array(projected.num_rows())?;
                let Some(mask) = evaluated
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::BooleanArray>()
                else {
                    return internal_err!(
                        "SharedCteScanExec predicate did not evaluate to BooleanArray"
                    );
                };
                let filtered = datafusion::arrow::compute::filter_record_batch(&projected, mask)?;
                if filtered.num_rows() == 0 {
                    Ok(None)
                } else {
                    Ok(Some(filtered))
                }
            })();
            futures::future::ready(result.transpose())
        });
        Ok(Box::pin(cooperative(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        ))))
    }
}

/// Returns the plan that produces the given shared CTEs for their references in the plan
/// and in the CTEs, where a CTE can refer to the CTEs before it. A CTE that is left with
/// fewer than two references is evaluated in place of its reference. The references of
/// each CTE are numbered (see [`SharedCteScanExec::with_reference`]).
pub fn share_ctes(
    plan: Arc<dyn ExecutionPlan>,
    ctes: Vec<(Arc<SharedCte>, Arc<dyn ExecutionPlan>)>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut plan = plan;
    let mut ctes = ctes;
    loop {
        // The samples of range repartitionings are references too, which the plan reads
        // before it runs (see `resolve_range_partitions`).
        let mut references: HashMap<usize, usize> = HashMap::new();
        for plan in std::iter::once(&plan).chain(ctes.iter().map(|(_, plan)| plan)) {
            apply_with_samples(plan, &mut |plan| {
                if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
                    *references.entry(scan.cte().id()).or_default() += 1;
                }
                Ok(())
            })?;
        }
        let count = |cte: &SharedCte| references.get(&cte.id()).copied().unwrap_or(0);
        let Some(position) = ctes.iter().position(|(cte, _)| count(cte) < 2) else {
            break;
        };
        let (single, body) = ctes.remove(position);
        if count(&single) == 0 {
            continue;
        }
        let inline = |plan: Arc<dyn ExecutionPlan>| {
            transform_up_with_samples(plan, &mut |plan| match plan
                .downcast_ref::<SharedCteScanExec>()
            {
                Some(scan) if scan.cte().id() == single.id() => {
                    let projected = project(Arc::clone(&body), scan.projection())?;
                    Ok(Transformed::yes(filter_plan(projected, scan.predicate())?))
                }
                _ => Ok(Transformed::no(plan)),
            })
        };
        plan = inline(plan)?;
        for (_, cte) in &mut ctes {
            *cte = inline(Arc::clone(cte))?;
        }
    }
    if ctes.is_empty() {
        return Ok(plan);
    }
    // Each reference reads the output of its shared CTE as one of its numbered readers.
    let mut references: HashMap<usize, usize> = HashMap::new();
    let mut number = |plan: Arc<dyn ExecutionPlan>| {
        transform_up_with_samples(
            plan,
            &mut |plan| match plan.downcast_ref::<SharedCteScanExec>() {
                Some(scan) => {
                    let count = references.entry(scan.cte().id()).or_default();
                    let scan = scan.with_reference(*count);
                    *count += 1;
                    Ok(Transformed::yes(Arc::new(scan) as Arc<dyn ExecutionPlan>))
                }
                None => Ok(Transformed::no(plan)),
            },
        )
    };
    let plan = number(plan)?;
    let ctes = ctes
        .into_iter()
        .map(|(cte, body)| Ok((cte, number(body)?)))
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(SharedCteExec::new(plan, ctes)))
}

/// Returns the plan of a shared CTE for a reference that reads the given columns.
fn project(
    plan: Arc<dyn ExecutionPlan>,
    projection: Option<&[usize]>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(projection) = projection else {
        return Ok(plan);
    };
    let schema = plan.schema();
    let expressions = projection
        .iter()
        .map(|&index| {
            let name = schema.field(index).name();
            ProjectionExpr::new(Arc::new(Column::new(name, index)), name.clone())
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(expressions, plan)?))
}

fn filter_plan(
    plan: Arc<dyn ExecutionPlan>,
    predicate: Option<&Arc<dyn PhysicalExpr>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    match predicate {
        Some(predicate) => Ok(Arc::new(
            datafusion::physical_plan::filter::FilterExec::try_new(Arc::clone(predicate), plan)?,
        )),
        None => Ok(plan),
    }
}

#[derive(Clone)]
struct CteConsumerRef {
    reference: usize,
    projection: Option<Vec<usize>>,
    scan_conjuncts: Vec<Arc<dyn PhysicalExpr>>,
    parent_filter_conjuncts: Vec<Arc<dyn PhysicalExpr>>,
}

fn plan_references_any_cte(
    plan: &Arc<dyn ExecutionPlan>,
    targets: &HashSet<*const SharedCte>,
) -> Result<bool> {
    let mut found = false;
    apply_with_samples(plan, &mut |node| {
        if let Some(scan) = node.downcast_ref::<SharedCteScanExec>()
            && targets.contains(&Arc::as_ptr(scan.cte()))
        {
            found = true;
        }
        Ok(())
    })?;
    Ok(found)
}

fn plan_contains_dynamic_filter(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;

    let mut found = false;
    plan.apply(|node| {
        node.apply_expressions(&mut |expr| {
            expr.apply(|e| {
                if e.is::<DynamicFilterPhysicalExpr>() {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

fn collect_dynamic_expr_ids(expr: &Arc<dyn PhysicalExpr>, out: &mut HashSet<u64>) -> Result<()> {
    use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;

    expr.apply(|e| {
        if let Some(df) = e.downcast_ref::<DynamicFilterPhysicalExpr>()
            && let Some(id) = df.expression_id()
        {
            out.insert(id);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

fn collect_cyclic_dynamic_expr_ids(
    plan: &Arc<dyn ExecutionPlan>,
    dependent_ctes: &HashSet<*const SharedCte>,
    cyclic_ids: &mut HashSet<u64>,
) -> Result<()> {
    use datafusion::physical_plan::joins::HashJoinExec;

    apply_with_samples(plan, &mut |node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>()
            && plan_references_any_cte(join.left(), dependent_ctes)?
        {
            node.apply_expressions(&mut |expr| {
                collect_dynamic_expr_ids(expr, cyclic_ids)?;
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(())
    })
}

fn collect_consumer_refs_in_plan(
    plan: &Arc<dyn ExecutionPlan>,
    target_cte: &Arc<SharedCte>,
    parent_filter: Option<&datafusion::physical_plan::filter::FilterExec>,
    in_sample: bool,
    out: &mut Vec<(CteConsumerRef, bool)>,
) -> Result<()> {
    use datafusion::physical_expr::utils::split_conjunction;
    use datafusion::physical_plan::filter::FilterExec;

    if let Some(range) = plan.downcast_ref::<crate::range_repartition::RangeRepartitionExec>() {
        let sample_plan = range.sample().plan();
        collect_consumer_refs_in_plan(&sample_plan, target_cte, None, true, out)?;
        collect_consumer_refs_in_plan(
            range.sample().resample_input(),
            target_cte,
            None,
            true,
            out,
        )?;
    }

    if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
        if Arc::ptr_eq(scan.cte(), target_cte) {
            let scan_conjuncts = scan
                .predicate()
                .map(|p| split_conjunction(p).into_iter().cloned().collect())
                .unwrap_or_default();
            let parent_filter_conjuncts = match parent_filter {
                Some(filter) if filter.fetch().is_none() && !in_sample => {
                    split_conjunction(filter.predicate())
                        .into_iter()
                        .cloned()
                        .collect()
                }
                _ => vec![],
            };
            out.push((
                CteConsumerRef {
                    reference: scan.reference,
                    projection: scan.projection.clone(),
                    scan_conjuncts,
                    parent_filter_conjuncts,
                },
                in_sample,
            ));
        }
        return Ok(());
    }

    let next_filter = if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        Some(filter)
    } else if is_value_preserving_single_child(plan) {
        parent_filter
    } else {
        None
    };
    for child in plan.children() {
        collect_consumer_refs_in_plan(child, target_cte, next_filter, in_sample, out)?;
    }
    Ok(())
}

/// Returns `true` only for single-child operators guaranteed to preserve every column's
/// value and index without filtering or mutating rows (e.g. exchanges, unbounded sorts,
/// and pure identity projections). Value-changing projections like `a + 1 AS a` return `false`.
fn is_value_preserving_single_child(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.children().len() != 1
        || plan.fetch().is_some()
        || plan.schema() != plan.children()[0].schema()
    {
        return false;
    }
    if plan.is::<datafusion::physical_plan::repartition::RepartitionExec>()
        || plan.is::<crate::repartition::ExplicitRepartitionExec>()
        || plan.is::<crate::coalesce::CoalesceExec>()
        || plan.is::<crate::key_distribution::KeyDistributionExec>()
        || plan.is::<crate::range_repartition::RangeRepartitionExec>()
    {
        return true;
    }
    if let Some(coalesce) = plan
        .downcast_ref::<datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec>(
    ) {
        return coalesce.fetch().is_none();
    }
    if let Some(sort) = plan.downcast_ref::<datafusion::physical_plan::sorts::sort::SortExec>() {
        return sort.fetch().is_none();
    }
    if let Some(spm) = plan.downcast_ref::<datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec>() {
        return spm.fetch().is_none();
    }
    if let Some(proj) = plan.downcast_ref::<datafusion::physical_plan::projection::ProjectionExec>()
    {
        return proj.expr().iter().enumerate().all(|(idx, pe)| {
            pe.expr
                .downcast_ref::<Column>()
                .is_some_and(|col| col.index() == idx)
        });
    }
    false
}

fn remap_scan_expr_to_cte(
    expr: &Arc<dyn PhysicalExpr>,
    projection: Option<&[usize]>,
    cte_schema: &SchemaRef,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let mut valid = true;
    let transformed = Arc::clone(expr).transform_up(|node| {
        let Some(col) = node.downcast_ref::<Column>() else {
            return Ok(Transformed::no(node));
        };
        let target_idx = match projection {
            Some(proj) => match proj.get(col.index()) {
                Some(&idx) => idx,
                None => {
                    valid = false;
                    return Ok(Transformed::no(node));
                }
            },
            None => col.index(),
        };
        let Some(field) = cte_schema.fields().get(target_idx) else {
            valid = false;
            return Ok(Transformed::no(node));
        };
        Ok(Transformed::yes(
            Arc::new(Column::new(field.name(), target_idx)) as Arc<dyn PhysicalExpr>,
        ))
    })?;
    Ok(valid.then_some(transformed.data))
}

fn expr_referenced_column_indices(expr: &Arc<dyn PhysicalExpr>) -> Result<HashSet<usize>> {
    let mut cols = HashSet::new();
    expr.apply(|node| {
        if let Some(col) = node.downcast_ref::<Column>() {
            cols.insert(col.index());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(cols)
}

fn plan_already_contains_expr(
    plan: &Arc<dyn ExecutionPlan>,
    target: &Arc<dyn PhysicalExpr>,
) -> Result<bool> {
    use datafusion::physical_expr::utils::split_conjunction;

    let mut found = false;
    plan.apply(|node| {
        node.apply_expressions(&mut |expr| {
            for conjunct in split_conjunction(expr) {
                if conjunct.as_ref() == target.as_ref() {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

fn propagate_consumer_filters_to_ctes(
    shared: &SharedCteExec,
    config: &datafusion::config::ConfigOptions,
    phase: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::conjunction;
    use datafusion::physical_expr::expressions::{BinaryExpr, DynamicFilterPhysicalExpr};
    use datafusion::physical_plan::filter_pushdown::PushedDown;
    use sail_common_datafusion::input_file::expression_references_input_file_metadata;

    use crate::filter_pushdown::is_volatile_expr;

    if shared.ctes.is_empty() {
        return Ok(None);
    }

    let mut new_input = Arc::clone(&shared.input);
    let mut new_ctes = shared.ctes.clone();
    let mut any_changed = false;

    for idx in (0..new_ctes.len()).rev() {
        let target_cte = Arc::clone(&new_ctes[idx].0);
        let cte_plan = Arc::clone(&new_ctes[idx].1);
        let cte_schema = cte_plan.schema();

        // Build transitive set of CTEs depending on `target_cte` (inclusive).
        let mut dependent_ctes: HashSet<*const SharedCte> = HashSet::new();
        dependent_ctes.insert(Arc::as_ptr(&target_cte));
        for (later_cte, later_plan) in &new_ctes[idx + 1..] {
            if plan_references_any_cte(later_plan, &dependent_ctes)? {
                dependent_ctes.insert(Arc::as_ptr(later_cte));
            }
        }

        // Identify any dynamic filter produced by a join whose build side depends on `target_cte`.
        let mut cyclic_ids = HashSet::new();
        collect_cyclic_dynamic_expr_ids(&new_input, &dependent_ctes, &mut cyclic_ids)?;
        for (_, later_plan) in &new_ctes[idx + 1..] {
            collect_cyclic_dynamic_expr_ids(later_plan, &dependent_ctes, &mut cyclic_ids)?;
        }

        // Collect all consumer references across `new_input` and downstream CTEs.
        let mut consumers = Vec::new();
        collect_consumer_refs_in_plan(&new_input, &target_cte, None, false, &mut consumers)?;
        for (_, later_plan) in &new_ctes[idx + 1..] {
            collect_consumer_refs_in_plan(later_plan, &target_cte, None, false, &mut consumers)?;
        }

        if consumers.is_empty() || consumers.iter().any(|(_, in_sample)| *in_sample) {
            continue;
        }

        let is_safe_expr = |expr: &Arc<dyn PhysicalExpr>| -> Result<bool> {
            if is_volatile_expr(expr) || expression_references_input_file_metadata(expr) {
                return Ok(false);
            }
            let mut ids = HashSet::new();
            collect_dynamic_expr_ids(expr, &mut ids)?;
            Ok(ids.is_disjoint(&cyclic_ids))
        };

        if consumers.len() == 1 {
            let consumer = &consumers[0].0;
            let mut candidates = Vec::new();
            let mut scan_candidate_indices = Vec::new();
            for (scan_pos, expr) in consumer.scan_conjuncts.iter().enumerate() {
                if !is_safe_expr(expr)? {
                    continue;
                }
                if let Some(remapped) =
                    remap_scan_expr_to_cte(expr, consumer.projection.as_deref(), &cte_schema)?
                    && !plan_already_contains_expr(&cte_plan, &remapped)?
                {
                    candidates.push(remapped);
                    scan_candidate_indices.push(Some(scan_pos));
                }
            }
            for expr in &consumer.parent_filter_conjuncts {
                if !is_safe_expr(expr)? {
                    continue;
                }
                if let Some(remapped) =
                    remap_scan_expr_to_cte(expr, consumer.projection.as_deref(), &cte_schema)?
                    && !plan_already_contains_expr(&cte_plan, &remapped)?
                {
                    candidates.push(remapped);
                    scan_candidate_indices.push(None);
                }
            }
            if candidates.is_empty() {
                continue;
            }
            let prop =
                crate::filter_pushdown::push_down_filters(&cte_plan, candidates, config, phase)?;
            if let Some(updated_cte_plan) = prop.updated_node {
                new_ctes[idx].1 = updated_cte_plan;
                any_changed = true;

                // Strip conjuncts from the single SharedCteScanExec when absorbed by the CTE
                // (exact `PushedDown::Yes`, or a `DynamicFilterPhysicalExpr` whose producer
                // already enforces exactness downstream), making single-consumer CTEs pure passthrough.
                let mut absorbed_scan_positions = HashSet::new();
                for (support, maybe_scan_pos) in
                    prop.filters.iter().zip(scan_candidate_indices.iter())
                {
                    if let Some(pos) = maybe_scan_pos
                        && (matches!(support, PushedDown::Yes)
                            || consumer.scan_conjuncts[*pos].is::<DynamicFilterPhysicalExpr>())
                    {
                        absorbed_scan_positions.insert(*pos);
                    }
                }
                if !absorbed_scan_positions.is_empty() {
                    let remaining: Vec<Arc<dyn PhysicalExpr>> = consumer
                        .scan_conjuncts
                        .iter()
                        .enumerate()
                        .filter(|&(pos, _)| !absorbed_scan_positions.contains(&pos))
                        .map(|(_, c)| Arc::clone(c))
                        .collect();
                    let new_scan_pred = (!remaining.is_empty()).then(|| conjunction(remaining));
                    let target_ref = consumer.reference;
                    let clear_scan =
                        |plan: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
                            plan.transform_up(|node| {
                                if let Some(scan) = node.downcast_ref::<SharedCteScanExec>()
                                    && Arc::ptr_eq(scan.cte(), &target_cte)
                                    && scan.reference == target_ref
                                {
                                    return Ok(Transformed::yes(Arc::new(
                                        scan.with_predicate(new_scan_pred.clone()),
                                    )
                                        as Arc<dyn ExecutionPlan>));
                                }
                                Ok(Transformed::no(node))
                            })
                            .map(|t| t.data)
                        };
                    new_input = clear_scan(new_input)?;
                    for (_, later_plan) in &mut new_ctes[idx + 1..] {
                        *later_plan = clear_scan(Arc::clone(later_plan))?;
                    }
                }
            }
        } else {
            // Multi-consumer rule: only push a disjunction `(DF_1 OR DF_2 ...)` when EVERY
            // consumer reference filters the SAME CTE column and has no producer dependency cycle.
            let mut per_consumer_by_col: Vec<HashMap<usize, Vec<Arc<dyn PhysicalExpr>>>> =
                Vec::with_capacity(consumers.len());
            for (consumer, _) in &consumers {
                let mut col_map: HashMap<usize, Vec<Arc<dyn PhysicalExpr>>> = HashMap::new();
                for expr in consumer
                    .scan_conjuncts
                    .iter()
                    .chain(consumer.parent_filter_conjuncts.iter())
                {
                    if !is_safe_expr(expr)? {
                        continue;
                    }
                    let Some(remapped) =
                        remap_scan_expr_to_cte(expr, consumer.projection.as_deref(), &cte_schema)?
                    else {
                        continue;
                    };
                    let cols = expr_referenced_column_indices(&remapped)?;
                    if cols.len() == 1
                        && let Some(&col_idx) = cols.iter().next()
                    {
                        col_map.entry(col_idx).or_default().push(remapped);
                    }
                }
                per_consumer_by_col.push(col_map);
            }

            let mut disjunctions = Vec::new();
            for col_idx in 0..cte_schema.fields().len() {
                if per_consumer_by_col
                    .iter()
                    .all(|m| m.get(&col_idx).is_some_and(|v| !v.is_empty()))
                {
                    let mut branch_exprs = Vec::with_capacity(per_consumer_by_col.len());
                    for m in &per_consumer_by_col {
                        let exprs = &m[&col_idx];
                        if !exprs.is_empty() {
                            branch_exprs.push(conjunction(exprs.clone()));
                        }
                    }
                    if branch_exprs.len() == per_consumer_by_col.len() {
                        let mut iter = branch_exprs.into_iter();
                        if let Some(first) = iter.next() {
                            let disj = iter.fold(first, |acc, next| {
                                Arc::new(BinaryExpr::new(acc, Operator::Or, next))
                                    as Arc<dyn PhysicalExpr>
                            });
                            if !plan_already_contains_expr(&cte_plan, &disj)? {
                                disjunctions.push(disj);
                            }
                        }
                    }
                }
            }

            if !disjunctions.is_empty() {
                let prop = crate::filter_pushdown::push_down_filters(
                    &cte_plan,
                    disjunctions,
                    config,
                    phase,
                )?;
                if let Some(updated_cte_plan) = prop.updated_node {
                    new_ctes[idx].1 = updated_cte_plan;
                    any_changed = true;
                }
            }
        }
    }

    if any_changed {
        Ok(Some(Arc::new(SharedCteExec::new(new_input, new_ctes))))
    } else {
        Ok(None)
    }
}

/// Returns the statistics of a reference that reads the given columns of a shared CTE
/// with the given statistics, as those of a projection of the plan of the CTE.
fn project_statistics(
    statistics: &Statistics,
    projection: Option<&[usize]>,
    schema: &SchemaRef,
) -> Statistics {
    let columns = statistics.column_statistics.len();
    let projected = match projection {
        None => statistics.clone(),
        Some(projection) if projection.iter().all(|&index| index < columns) => {
            let mut projected = statistics.clone().project(Some(&projection));
            projected.calculate_total_byte_size(schema);
            projected
        }
        Some(_) => Statistics::new_unknown(schema),
    };
    if projected.column_statistics.len() == schema.fields().len() {
        projected
    } else {
        let mut output = Statistics::new_unknown(schema);
        output.num_rows = statistics.num_rows;
        output
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::union::UnionExec;

    use super::*;

    fn plan(partitions: usize) -> Result<(SchemaRef, Arc<dyn ExecutionPlan>)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let partitions = (0..partitions as i64)
            .map(|partition| {
                (0..4)
                    .map(|batch| {
                        let a = (0..1024).map(|row| partition * 10000 + batch * 1024 + row);
                        Ok(RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![
                                Arc::new(Int64Array::from_iter_values(a.clone())),
                                Arc::new(Int64Array::from_iter_values(a.map(|x| -x))),
                            ],
                        )?)
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let plan = MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
        Ok((schema, plan))
    }

    async fn read(memory_limit: Option<usize>, disk: bool) -> Result<(Vec<i64>, usize)> {
        let (schema, producer) = plan(3)?;
        let cte = Arc::new(SharedCte::new(
            0,
            "c".to_string(),
            Partitioning::UnknownPartitioning(3),
        ));
        let statistics = Statistics::new_unknown(&schema);
        let scan = |column: usize, reference: usize| -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(
                SharedCteScanExec::new(
                    Arc::clone(&cte),
                    Arc::new(schema.project(&[column])?),
                    &statistics,
                    Some(vec![column]),
                )
                .with_reference(reference),
            ))
        };
        let input = UnionExec::try_new(vec![scan(1, 0)?, scan(0, 1)?])?;
        let shared = Arc::new(SharedCteExec::new(
            input,
            vec![(Arc::clone(&cte), producer)],
        ));
        let mut runtime = RuntimeEnvBuilder::new();
        if let Some(memory_limit) = memory_limit {
            runtime = runtime.with_memory_limit(memory_limit, 1.0);
        }
        if !disk {
            runtime = runtime.with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            );
        }
        let context = Arc::new(TaskContext::default().with_runtime(runtime.build_arc()?));
        let batches = collect(
            Arc::clone(&shared) as Arc<dyn ExecutionPlan>,
            Arc::clone(&context),
        )
        .await?;
        // The output is released once every partition of every reference is read.
        assert!(cte.state()?.output.is_none());
        // The plan is executed again, and produces the shared CTE again.
        let again = collect(Arc::clone(&shared) as Arc<dyn ExecutionPlan>, context).await?;
        assert_eq!(
            again.iter().map(|x| x.num_rows()).sum::<usize>(),
            batches.iter().map(|x| x.num_rows()).sum::<usize>()
        );
        let mut values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .map(|x| x.values().to_vec())
                    .unwrap_or_default()
            })
            .collect::<Vec<_>>();
        values.sort_unstable();
        let spilled = shared
            .metrics()
            .and_then(|metrics| metrics.spill_count())
            .unwrap_or(0);
        Ok((values, spilled))
    }

    #[tokio::test]
    async fn test_shared_cte_is_read_by_every_reference() -> Result<()> {
        let mut expected = (0..3)
            .flat_map(|partition| (0..4096).map(move |row| partition * 10000 + row))
            .flat_map(|x| [x, -x])
            .collect::<Vec<i64>>();
        expected.sort_unstable();
        let (values, spilled) = read(None, true).await?;
        assert_eq!(values, expected);
        assert_eq!(spilled, 0);
        let (values, _) = read(Some(64 * 1024), true).await?;
        assert_eq!(values, expected);
        // The output stays in memory when temporary files are disabled.
        let (values, spilled) = read(Some(64 * 1024), false).await?;
        assert_eq!(values, expected);
        assert_eq!(spilled, 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_cte_in_the_build_side_of_a_nested_loop_join_is_read_again() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_plan::common::collect as common_collect;

        let (schema, producer) = plan(1)?;
        let statistics = Statistics::new_unknown(&schema);
        let (_, right) = plan(1)?;
        for nested_loop_join in [true, false] {
            let cte = Arc::new(SharedCte::new(
                0,
                "c".to_string(),
                Partitioning::UnknownPartitioning(1),
            ));
            let scan = |reference: usize| -> Arc<dyn ExecutionPlan> {
                Arc::new(
                    SharedCteScanExec::new(
                        Arc::clone(&cte),
                        Arc::clone(&schema),
                        &statistics,
                        None,
                    )
                    .with_reference(reference),
                )
            };
            let build = scan(0);
            let input: Arc<dyn ExecutionPlan> = if nested_loop_join {
                let join = NestedLoopJoinExec::try_new(
                    Arc::clone(&build),
                    Arc::clone(&right),
                    None,
                    &JoinType::LeftSemi,
                    None,
                )?;
                UnionExec::try_new(vec![Arc::new(join), scan(1)])?
            } else {
                UnionExec::try_new(vec![Arc::clone(&build), scan(1)])?
            };
            let shared = Arc::new(SharedCteExec::new(
                Arc::clone(&input),
                vec![(Arc::clone(&cte), Arc::clone(&producer))],
            ));
            let runtime = RuntimeEnvBuilder::new().with_memory_limit(64 * 1024 * 1024, 1.0);
            let context = Arc::new(TaskContext::default().with_runtime(runtime.build_arc()?));
            // The other reference reads every row before the build side is read.
            let other = input.output_partitioning().partition_count() - 1;
            let rows = common_collect(shared.execute(other, Arc::clone(&context))?).await?;
            assert_eq!(rows.iter().map(|x| x.num_rows()).sum::<usize>(), 4096);
            // The build side is read, and read again from the beginning, as the join does
            // after the memory pool refuses to keep it in memory.
            let first = common_collect(build.execute(0, Arc::clone(&context))?).await?;
            assert_eq!(first.iter().map(|x| x.num_rows()).sum::<usize>(), 4096);
            let again = build.execute(0, Arc::clone(&context));
            if nested_loop_join {
                let again = common_collect(again?).await?;
                assert_eq!(again.iter().map(|x| x.num_rows()).sum::<usize>(), 4096);
            } else {
                let failed = match again {
                    Ok(again) => common_collect(again).await.is_err(),
                    Err(_) => true,
                };
                assert!(failed);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_cte_reference_yields_when_its_budget_is_spent() -> Result<()> {
        use std::task::Poll;

        use datafusion::physical_plan::common::collect as common_collect;
        use datafusion_common::DataFusionError;

        const BATCHES: usize = 512;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..8))],
        )?;
        let producer =
            MemorySourceConfig::try_new_exec(&[vec![batch; BATCHES]], Arc::clone(&schema), None)?;
        let cte = Arc::new(SharedCte::new(
            0,
            "c".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let statistics = Statistics::new_unknown(&schema);
        let scan = |reference: usize| -> Arc<dyn ExecutionPlan> {
            Arc::new(
                SharedCteScanExec::new(Arc::clone(&cte), Arc::clone(&schema), &statistics, None)
                    .with_reference(reference),
            )
        };
        let input = UnionExec::try_new(vec![scan(0), scan(1)])?;
        let shared = Arc::new(SharedCteExec::new(
            input,
            vec![(Arc::clone(&cte), producer)],
        ));
        let context = Arc::new(TaskContext::default());
        // The second reference reads every batch, which is kept for the first one.
        let rows = common_collect(shared.execute(1, Arc::clone(&context))?).await?;
        assert_eq!(rows.len(), BATCHES);
        // The first reference reads kept batches, which are always ready, and yields to
        // other tasks when the scheduling budget of its task is spent.
        let mut stream = shared.execute(0, Arc::clone(&context))?;
        let mut read = 0;
        let ready = std::future::poll_fn(|cx| {
            loop {
                match stream.poll_next_unpin(cx) {
                    Poll::Ready(Some(batch)) => {
                        batch?;
                        read += 1;
                    }
                    Poll::Ready(None) => return Poll::Ready(Ok::<_, DataFusionError>(false)),
                    Poll::Pending => return Poll::Ready(Ok(true)),
                }
            }
        })
        .await?;
        assert!(ready, "read {read} batches without yielding");
        assert!(read < BATCHES);
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_cte_error_reaches_every_reference() -> Result<()> {
        use datafusion::arrow::array::StringArray;
        use datafusion::physical_expr::expressions::{CastExpr, Column};
        use datafusion::physical_plan::projection::ProjectionExec;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["1", "x"]))],
        )?;
        let source = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;
        // The cast fails when the CTE is produced.
        let cast = Arc::new(CastExpr::new(
            Arc::new(Column::new("a", 0)),
            DataType::Int64,
            None,
        ));
        let producer: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![(cast as _, "a".to_string())],
            source,
        )?);
        let schema = producer.schema();
        let cte = Arc::new(SharedCte::new(
            0,
            "c".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let statistics = Statistics::new_unknown(&schema);
        let scan = |reference: usize| -> Arc<dyn ExecutionPlan> {
            Arc::new(
                SharedCteScanExec::new(Arc::clone(&cte), Arc::clone(&schema), &statistics, None)
                    .with_reference(reference),
            )
        };
        let input = UnionExec::try_new(vec![scan(0), scan(1)])?;
        let shared = Arc::new(SharedCteExec::new(input, vec![(cte, producer)]));
        let context = Arc::new(TaskContext::default());
        for partition in 0..2 {
            let stream = shared.execute(partition, Arc::clone(&context))?;
            let result = datafusion::physical_plan::common::collect(stream).await;
            assert!(result.is_err());
        }
        Ok(())
    }

    #[test]
    fn test_shared_cte_reference_partitioning() -> Result<()> {
        let (schema, _) = plan(1)?;
        let partitioning = Partitioning::Hash(vec![Arc::new(Column::new("b", 1))], 3);
        let cte = Arc::new(SharedCte::new(0, "c".to_string(), partitioning));
        let statistics = Statistics::new_unknown(&schema);
        let scan = |projection: Option<Vec<usize>>| -> Result<Partitioning> {
            let schema = match &projection {
                Some(projection) => Arc::new(schema.project(projection)?),
                None => Arc::clone(&schema),
            };
            let scan = SharedCteScanExec::new(Arc::clone(&cte), schema, &statistics, projection);
            Ok(scan.properties().output_partitioning().clone())
        };
        // The reference is partitioned by the hash key of the CTE if it reads the key.
        assert_eq!(scan(None)?.to_string(), "Hash([b@1], 3)");
        assert_eq!(scan(Some(vec![1, 0]))?.to_string(), "Hash([b@0], 3)");
        assert_eq!(scan(Some(vec![0]))?.to_string(), "UnknownPartitioning(3)");
        Ok(())
    }

    /// Reads twice a shared CTE of three partitions with the given numbers of batches of
    /// 1 MiB, and returns the number of rows and the number of rows written to disk.
    async fn read_large(batches: [usize; 3], runtime: RuntimeEnvBuilder) -> Result<(usize, usize)> {
        const ROWS: usize = 1024 * 1024 / 8;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..ROWS as i64))],
        )?;
        let partitions = batches.map(|n| vec![batch.clone(); n]);
        let producer = MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
        let cte = Arc::new(SharedCte::new(
            0,
            "c".to_string(),
            Partitioning::UnknownPartitioning(3),
        ));
        let statistics = Statistics::new_unknown(&schema);
        let scan = |reference: usize| -> Arc<dyn ExecutionPlan> {
            Arc::new(
                SharedCteScanExec::new(Arc::clone(&cte), Arc::clone(&schema), &statistics, None)
                    .with_reference(reference),
            )
        };
        let input = UnionExec::try_new(vec![scan(0), scan(1)])?;
        let shared = Arc::new(SharedCteExec::new(
            input,
            vec![(Arc::clone(&cte), producer)],
        ));
        let context = Arc::new(TaskContext::default().with_runtime(runtime.build_arc()?));
        let mut rows = 0;
        for partition in 0..6 {
            let mut stream = shared.execute(partition, Arc::clone(&context))?;
            while let Some(batch) = stream.next().await {
                rows += batch?.num_rows();
            }
        }
        let spilled = shared
            .metrics()
            .and_then(|metrics| metrics.spilled_rows())
            .unwrap_or(0);
        Ok((rows / ROWS, spilled / ROWS))
    }

    #[tokio::test]
    async fn test_shared_cte_stays_in_memory_under_an_unbounded_pool() -> Result<()> {
        // A CTE of 128 MiB is not written to disk.
        let (rows, spilled) = read_large([64, 32, 32], RuntimeEnvBuilder::new()).await?;
        assert_eq!((rows, spilled), (256, 0));
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_cte_copies_batches_larger_than_the_batch_size() -> Result<()> {
        use datafusion::arrow::array::StringArray;
        use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
        use datafusion::prelude::SessionConfig;

        const BATCH_SIZE: usize = 1024;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, false),
        ]));
        let rows = 4 * BATCH_SIZE + 1;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows as i64)),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|x| format!("value {x}")),
                )),
            ],
        )?;
        // A source that returns the batch as it is, as a window does with a whole partition.
        #[derive(Debug)]
        struct OneBatch(RecordBatch);
        impl PartitionStream for OneBatch {
            fn schema(&self) -> &SchemaRef {
                self.0.schema_ref()
            }

            fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
                let stream = futures::stream::iter(vec![Ok(self.0.clone())]);
                Box::pin(RecordBatchStreamAdapter::new(self.0.schema(), stream))
            }
        }
        let producer: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(
            Arc::clone(&schema),
            vec![Arc::new(OneBatch(batch.clone()))],
            None,
            vec![],
            false,
            None,
        )?);
        let cte = Arc::new(SharedCte::new(
            0,
            "c".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let statistics = Statistics::new_unknown(&schema);
        let scan = |reference: usize| -> Arc<dyn ExecutionPlan> {
            Arc::new(
                SharedCteScanExec::new(Arc::clone(&cte), Arc::clone(&schema), &statistics, None)
                    .with_reference(reference),
            )
        };
        let input = UnionExec::try_new(vec![scan(0), scan(1)])?;
        let shared = Arc::new(SharedCteExec::new(
            input,
            vec![(Arc::clone(&cte), producer)],
        ));
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(BATCH_SIZE)),
        );
        for partition in 0..2 {
            let mut stream = shared.execute(partition, Arc::clone(&context))?;
            let mut batches = vec![];
            while let Some(batch) = stream.next().await {
                batches.push(batch?);
            }
            // Each batch that a reference reads is a copy of a part of the batch, which
            // does not keep the memory of the whole batch.
            assert!(batches.iter().all(|x| x.num_rows() <= BATCH_SIZE));
            let size = batches
                .iter()
                .map(|x| x.get_array_memory_size())
                .sum::<usize>();
            assert!(
                size * 2 <= batch.get_array_memory_size() * 3,
                "{size} {}",
                batch.get_array_memory_size()
            );
            let read = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
            assert_eq!(read, batch);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_cte_spills_under_a_bounded_pool() -> Result<()> {
        // The second reference reads after the first one, so the CTE is kept for it. Under
        // a memory limit, the kept batches are written to disk, even if the pool has room
        // for them, so that they take no memory that other operators may need.
        for limit in [1024 * 1024 * 1024, 16 * 1024 * 1024] {
            let runtime = RuntimeEnvBuilder::new().with_memory_limit(limit, 1.0);
            let (rows, spilled) = read_large([16, 8, 8], runtime).await?;
            assert_eq!(rows, 64);
            assert!(spilled >= 16, "spilled {spilled}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_cte_stays_in_memory_without_temporary_files() -> Result<()> {
        use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};

        // The CTE is kept outside the pool when it cannot be spilled, which is not an error.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(4 * 1024 * 1024, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            );
        let (rows, spilled) = read_large([16, 8, 8], runtime).await?;
        assert_eq!((rows, spilled), (64, 0));
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_cte_spill_failure_is_an_error() -> Result<()> {
        // The temporary files of the CTE exceed the size that they are allowed to have.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(4 * 1024 * 1024, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_max_temp_directory_size(1024 * 1024),
            );
        let result = read_large([16, 0, 0], runtime).await;
        assert!(result.is_err());
        Ok(())
    }

    #[test]
    fn test_shared_cte_reference_statistics() -> Result<()> {
        use datafusion::common::stats::Precision;
        use datafusion::common::{ColumnStatistics, ScalarValue};

        let (schema, _) = plan(1)?;
        let cte = Arc::new(SharedCte::new(
            0,
            "c".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let column = |min: i64, max: i64| ColumnStatistics {
            min_value: Precision::Exact(ScalarValue::Int64(Some(min))),
            max_value: Precision::Exact(ScalarValue::Int64(Some(max))),
            null_count: Precision::Exact(0),
            distinct_count: Precision::Inexact(10),
            ..ColumnStatistics::new_unknown()
        };
        let statistics = Statistics {
            num_rows: Precision::Exact(10),
            total_byte_size: Precision::Exact(160),
            column_statistics: vec![column(0, 9), column(-9, 0)],
        };
        let scan = |projection: Option<Vec<usize>>| -> Result<Arc<Statistics>> {
            let schema = match &projection {
                Some(projection) => Arc::new(schema.project(projection)?),
                None => Arc::clone(&schema),
            };
            let scan = SharedCteScanExec::new(Arc::clone(&cte), schema, &statistics, projection);
            scan.statistics_from_inputs(&[], &StatisticsArgs::new())
        };
        // A reference has the statistics of the CTE, projected to the columns it reads.
        assert_eq!(*scan(None)?, statistics);
        let projected = scan(Some(vec![1]))?;
        assert_eq!(projected.num_rows, Precision::Exact(10));
        assert_eq!(projected.total_byte_size, Precision::Exact(80));
        assert_eq!(projected.column_statistics, vec![column(-9, 0)]);
        Ok(())
    }

    #[test]
    fn test_shared_cte_restrictions_of_every_reference() -> Result<()> {
        let (schema, keys) = plan(1)?;
        let cte = |id: usize| {
            Arc::new(SharedCte::new(
                id,
                "c".to_string(),
                Partitioning::UnknownPartitioning(1),
            ))
        };
        let statistics = Statistics::new_unknown(&schema);
        let scan = |cte: &Arc<SharedCte>, columns: &[usize]| -> Arc<dyn ExecutionPlan> {
            let mut scan =
                SharedCteScanExec::new(Arc::clone(cte), Arc::clone(&schema), &statistics, None);
            for &column in columns {
                scan = scan.with_restriction(SharedCteRestriction {
                    keys: Arc::clone(&keys),
                    columns: vec![column],
                    null_equality: NullEquality::NullEqualsNothing,
                });
            }
            Arc::new(scan)
        };
        let (a, b) = (cte(0), cte(1));
        // Every reference of the first CTE is restricted, in both plans, and one reference
        // of the second CTE reads all the rows.
        let plans: Vec<Arc<dyn ExecutionPlan>> = vec![
            UnionExec::try_new(vec![scan(&a, &[0]), scan(&b, &[0])])?,
            UnionExec::try_new(vec![scan(&a, &[1, 0]), scan(&b, &[])])?,
        ];
        let restrictions = shared_cte_restrictions(&plans);
        assert_eq!(restrictions.keys().collect::<Vec<_>>(), vec![&0]);
        let columns = restrictions[&0]
            .iter()
            .map(|reference| reference.iter().map(|x| x.columns.clone()).collect())
            .collect::<Vec<Vec<_>>>();
        assert_eq!(columns, vec![vec![vec![0]], vec![vec![1], vec![0]]]);
        // The numbered reference remains restricted.
        let numbered = scan(&a, &[1]);
        let numbered: Arc<dyn ExecutionPlan> = match numbered.downcast_ref::<SharedCteScanExec>() {
            Some(scan) => Arc::new(scan.with_reference(1)),
            None => numbered,
        };
        assert_eq!(shared_cte_restrictions([&numbered]).len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_cte_keeps_its_partitioning() -> Result<()> {
        // The plan that produces the CTE has three partitions when it is executed, while
        // the references were planned for two.
        let (schema, producer) = plan(3)?;
        let cte = Arc::new(SharedCte::new(
            0,
            "c".to_string(),
            Partitioning::UnknownPartitioning(2),
        ));
        let statistics = Statistics::new_unknown(&schema);
        let scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&cte),
            Arc::clone(&schema),
            &statistics,
            None,
        ));
        assert_eq!(scan.output_partitioning().partition_count(), 2);
        let shared = Arc::new(SharedCteExec::new(scan, vec![(cte, producer)]));
        let batches = collect(shared, Arc::new(TaskContext::default())).await?;
        let rows = batches.iter().map(|batch| batch.num_rows()).sum::<usize>();
        assert_eq!(rows, 3 * 4096);
        Ok(())
    }
}
