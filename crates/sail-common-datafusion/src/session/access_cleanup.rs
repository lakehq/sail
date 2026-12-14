// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions,
};
use datafusion_common::{
    DFSchemaRef, Result, internal_datafusion_err, plan_datafusion_err, plan_err,
};
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use futures::Stream;
use pin_project_lite::pin_project;

use crate::catalog::{TableAccessCleanup, TableAccessCleanupGuard};

/// Transparent wrapper for runtime [`TableAccessCleanup`] handles inside
/// [`AccessCleanupNode`], keeping logical-plan equality, hashing, ordering, and
/// debug formatting independent of runtime cleanup closures.
#[derive(Clone, Default)]
struct IgnoredCleanup(Vec<TableAccessCleanup>);

impl fmt::Debug for IgnoredCleanup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<redacted: {} cleanup(s)>", self.0.len())
    }
}

impl PartialEq for IgnoredCleanup {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for IgnoredCleanup {}

impl Hash for IgnoredCleanup {
    fn hash<H: Hasher>(&self, _state: &mut H) {}
}

impl PartialOrd for IgnoredCleanup {
    fn partial_cmp(&self, _other: &Self) -> Option<Ordering> {
        Some(Ordering::Equal)
    }
}

/// Logical plan wrapper that carries runtime [`TableAccessCleanup`] handles
/// alongside a plan without polluting serializable catalog IR types.
#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct AccessCleanupNode {
    input: Arc<LogicalPlan>,
    cleanups: IgnoredCleanup,
}

impl AccessCleanupNode {
    pub fn new(input: LogicalPlan, cleanups: Vec<TableAccessCleanup>) -> Self {
        Self {
            input: Arc::new(input),
            cleanups: IgnoredCleanup(cleanups),
        }
    }

    /// Wraps `plan` in an [`AccessCleanupNode`] if `cleanups` is non-empty;
    /// otherwise returns `plan` unchanged.
    pub fn wrap(plan: LogicalPlan, cleanups: Vec<TableAccessCleanup>) -> LogicalPlan {
        if cleanups.is_empty() {
            return plan;
        }
        LogicalPlan::Extension(Extension {
            node: Arc::new(Self::new(plan, cleanups)),
        })
    }

    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    pub fn cleanups(&self) -> &[TableAccessCleanup] {
        &self.cleanups.0
    }
}

impl UserDefinedLogicalNodeCore for AccessCleanupNode {
    fn name(&self) -> &str {
        "AccessCleanup"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() {
            return plan_err!("{} does not accept expressions", self.name());
        }
        let [input]: [LogicalPlan; 1] = inputs.try_into().map_err(|inputs: Vec<_>| {
            plan_datafusion_err!(
                "{} requires exactly 1 input, got {}",
                self.name(),
                inputs.len()
            )
        })?;
        Ok(Self {
            input: Arc::new(input),
            cleanups: self.cleanups.clone(),
        })
    }

    fn necessary_children_exprs(&self, _output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        None
    }
}

/// Removes all [`AccessCleanupNode`] wrappers across a logical plan tree using
/// [`TreeNode::transform_up`] and returns the stripped plan together with all
/// collected cleanup handles.
pub fn strip_access_cleanup_nodes(
    plan: LogicalPlan,
) -> Result<(LogicalPlan, Vec<TableAccessCleanup>)> {
    let mut cleanups = Vec::new();
    let stripped = plan
        .transform_up(|node| {
            if let LogicalPlan::Extension(extension) = &node
                && let Some(cleanup_node) =
                    extension.node.as_any().downcast_ref::<AccessCleanupNode>()
            {
                cleanups.extend(cleanup_node.cleanups().iter().cloned());
                return Ok(Transformed::yes(cleanup_node.input().clone()));
            }
            Ok(Transformed::no(node))
        })
        .data()?;
    Ok((stripped, cleanups))
}

/// Physical plan wrapper that carries runtime [`TableAccessCleanup`] handles
/// through physical planning and optimization until stripped by
/// [`extract_access_cleanups`] before execution or serialization.
#[derive(Debug, Clone)]
pub struct AccessCleanupExec {
    input: Arc<dyn ExecutionPlan>,
    cleanups: Vec<TableAccessCleanup>,
    properties: Arc<PlanProperties>,
}

impl AccessCleanupExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, cleanups: Vec<TableAccessCleanup>) -> Self {
        let properties = Arc::new(input.properties().as_ref().clone());
        Self {
            input,
            cleanups,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn cleanups(&self) -> &[TableAccessCleanup] {
        &self.cleanups
    }
}

impl DisplayAs for AccessCleanupExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AccessCleanupExec")
    }
}

impl ExecutionPlan for AccessCleanupExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        // Never cause EnforceDistribution to insert a RepartitionExec above commit/barrier nodes.
        vec![false]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] =
            children.try_into().map_err(|children: Vec<_>| {
                internal_datafusion_err!(
                    "{} requires exactly 1 child, got {}",
                    self.name(),
                    children.len()
                )
            })?;
        Ok(Arc::new(Self::new(input, self.cleanups.clone())))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self.input.execute(partition, context)?;
        if self.cleanups.is_empty() {
            return Ok(stream);
        }
        Ok(Box::pin(DropOnlyCleanupStream {
            inner: stream,
            _cleanups: self.cleanups.clone(),
        }))
    }
}

/// Removes all [`AccessCleanupExec`] nodes across a physical execution plan tree
/// using [`TreeNode::transform_up`] and returns the stripped plan together with
/// all collected cleanup handles.
pub fn extract_access_cleanups(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, Vec<TableAccessCleanup>)> {
    let mut cleanups = Vec::new();
    let stripped = plan
        .transform_up(|node| {
            if let Some(cleanup_exec) = node.downcast_ref::<AccessCleanupExec>() {
                cleanups.extend(cleanup_exec.cleanups().iter().cloned());
                return Ok(Transformed::yes(Arc::clone(cleanup_exec.input())));
            }
            Ok(Transformed::no(node))
        })
        .data()?;
    Ok((stripped, cleanups))
}

pin_project! {
    /// Drop-only cleanup stream returned by [`AccessCleanupExec::execute`] when a
    /// plan is executed directly per-partition without [`extract_access_cleanups`].
    ///
    /// Cloned [`TableAccessCleanup`] handles are held until drop without calling
    /// [`TableAccessCleanup::run_now`] on individual partition EOF/error so sibling
    /// partitions do not lose credentials prematurely.
    struct DropOnlyCleanupStream {
        #[pin]
        inner: SendableRecordBatchStream,
        _cleanups: Vec<TableAccessCleanup>,
    }
}

impl Stream for DropOnlyCleanupStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl RecordBatchStream for DropOnlyCleanupStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

pin_project! {
    /// Eager cleanup stream wrapper used by job runners on the single merged output
    /// stream after [`extract_access_cleanups`].
    ///
    /// Runs all attached cleanups synchronously before yielding terminal EOF
    /// (`Poll::Ready(None)`) or terminal error (`Poll::Ready(Some(Err(_)))`), and
    /// automatically on [`Drop`] if dropped early.
    pub struct AccessCleanupStream {
        #[pin]
        inner: SendableRecordBatchStream,
        cleanups: TableAccessCleanupGuard,
    }
}

impl AccessCleanupStream {
    pub fn new(
        inner: SendableRecordBatchStream,
        cleanups: impl IntoIterator<Item = TableAccessCleanup>,
    ) -> Self {
        Self {
            inner,
            cleanups: TableAccessCleanupGuard::new(cleanups),
        }
    }

    /// Wraps `stream` in an [`AccessCleanupStream`] if `cleanups` is non-empty;
    /// otherwise returns `stream` unchanged.
    pub fn wrap(
        stream: SendableRecordBatchStream,
        cleanups: Vec<TableAccessCleanup>,
    ) -> SendableRecordBatchStream {
        if cleanups.is_empty() {
            return stream;
        }
        Box::pin(Self::new(stream, cleanups))
    }
}

impl Stream for AccessCleanupStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        let poll = this.inner.poll_next(cx);
        if matches!(poll, Poll::Ready(None) | Poll::Ready(Some(Err(_)))) {
            this.cleanups.run_now();
        }
        poll
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl RecordBatchStream for AccessCleanupStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion_common::{DFSchema, exec_err};
    use datafusion_expr::EmptyRelation;
    use futures::{StreamExt, stream};

    use super::*;
    use crate::rename::physical_plan::rename_physical_plan;

    fn hash_of<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    fn empty_logical_plan() -> LogicalPlan {
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        })
    }

    #[test]
    fn access_cleanup_node_transparent_traits_and_stripping() -> Result<()> {
        let base = empty_logical_plan();
        assert_eq!(AccessCleanupNode::wrap(base.clone(), vec![]), base);

        let count = Arc::new(AtomicUsize::new(0));
        let make = || {
            let c = Arc::clone(&count);
            TableAccessCleanup::new(move || {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        };

        let node_a = AccessCleanupNode::new(base.clone(), vec![make()]);
        let node_b = AccessCleanupNode::new(base.clone(), vec![]);
        assert_eq!(node_a, node_b);
        assert_eq!(node_a.partial_cmp(&node_b), Some(Ordering::Equal));
        assert_eq!(hash_of(&node_a), hash_of(&node_b));
        assert!(format!("{node_a:?}").contains("<redacted:"));
        assert!(node_a.with_exprs_and_inputs(vec![], vec![]).is_err());

        let nested = AccessCleanupNode::wrap(
            AccessCleanupNode::wrap(base.clone(), vec![make()]),
            vec![make()],
        );
        let (stripped, cleanups) = strip_access_cleanup_nodes(nested)?;
        assert_eq!(stripped, base);
        assert_eq!(cleanups.len(), 2);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        drop(node_a);
        drop(cleanups);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 3);
        Ok(())
    }

    #[test]
    fn extract_access_cleanups_strips_below_projection_and_preserves_properties() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let empty: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let count = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&count);
        let cleanup = TableAccessCleanup::new(move || {
            c.fetch_add(1, AtomicOrdering::SeqCst);
        });

        let exec = Arc::new(AccessCleanupExec::new(Arc::clone(&empty), vec![cleanup]));
        assert_eq!(exec.benefits_from_input_partitioning(), vec![false]);
        assert_eq!(exec.maintains_input_order(), vec![true]);

        // Recomputes properties on replace_children.
        let new_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Utf8, true)]));
        let new_empty: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&new_schema)));
        let opts = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
        let rebuilt = Arc::clone(&exec).replace_children(vec![new_empty], opts)?;
        assert_eq!(rebuilt.schema(), new_schema);
        assert!(Arc::clone(&exec).replace_children(vec![], opts).is_err());

        // Wrapped underneath a ProjectionExec (matching rename_physical_plan).
        let wrapped = rename_physical_plan(exec, &["renamed_id".to_string()])?;
        drop(rebuilt);
        let (stripped, cleanups) = extract_access_cleanups(wrapped)?;
        assert_eq!(cleanups.len(), 1);
        assert_eq!(stripped.schema().field(0).name(), "renamed_id");
        assert!(
            stripped
                .children()
                .first()
                .is_some_and(|child| child.downcast_ref::<EmptyExec>().is_some())
        );
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);
        drop(cleanups);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn access_cleanup_exec_execute_is_drop_only_across_partitions() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let empty: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        let count = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&count);
        let exec = Arc::new(AccessCleanupExec::new(
            empty,
            vec![TableAccessCleanup::new(move || {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })],
        ));
        let task_ctx = Arc::new(TaskContext::default());
        let mut s0 = exec.execute(0, Arc::clone(&task_ctx))?;
        let s1 = exec.execute(0, task_ctx)?;
        drop(exec);

        // Exhausting and dropping s0 must NOT trigger cleanup while s1 is still alive.
        assert!(s0.next().await.is_none());
        drop(s0);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        drop(s1);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn access_cleanup_stream_runs_before_eof_error_and_on_early_drop() {
        let schema = Arc::new(Schema::empty());

        // 1. Runs before EOF (None) is returned.
        let eof_count = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&eof_count);
        let inner: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::empty(),
        ));
        let mut s = AccessCleanupStream::wrap(
            inner,
            vec![TableAccessCleanup::new(move || {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })],
        );
        assert!(s.next().await.is_none());
        assert_eq!(eof_count.load(AtomicOrdering::SeqCst), 1);
        drop(s);
        assert_eq!(eof_count.load(AtomicOrdering::SeqCst), 1);

        // 2. Runs before terminal Err is returned.
        let err_count = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&err_count);
        let inner: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::once(async { exec_err!("boom") }),
        ));
        let mut s = AccessCleanupStream::wrap(
            inner,
            vec![TableAccessCleanup::new(move || {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })],
        );
        assert!(s.next().await.unwrap().is_err());
        assert_eq!(err_count.load(AtomicOrdering::SeqCst), 1);
        drop(s);
        assert_eq!(err_count.load(AtomicOrdering::SeqCst), 1);

        // 3. Runs on early drop without polling.
        let drop_count = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&drop_count);
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, stream::pending()));
        let s = AccessCleanupStream::wrap(
            inner,
            vec![TableAccessCleanup::new(move || {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })],
        );
        assert_eq!(drop_count.load(AtomicOrdering::SeqCst), 0);
        drop(s);
        assert_eq!(drop_count.load(AtomicOrdering::SeqCst), 1);
    }
}
