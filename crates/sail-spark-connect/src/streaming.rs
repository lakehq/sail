// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{PlanType, StringifiedPlan};
use futures::StreamExt;
use sail_common::runtime::{HandleExt, RuntimeHandle};
use sail_common_datafusion::error::CommonErrorCause;
use sail_python_udf::error::PyErrExtractor;
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch};

use crate::error::{SparkError, SparkResult, SparkThrowable};
use crate::spark::connect;

pub struct StreamingQuery {
    name: String,
    info: Vec<StringifiedPlan>,
    error: watch::Receiver<Option<SparkThrowable>>,
    stopped: watch::Receiver<bool>,
    signal: Option<oneshot::Sender<()>>,
    awaitable: bool,
}

impl StreamingQuery {
    pub fn new(
        name: String,
        info: Vec<StringifiedPlan>,
        stream: SendableRecordBatchStream,
        runtime: &RuntimeHandle,
    ) -> Self {
        let (signal_tx, signal_rx) = oneshot::channel();
        let (error_tx, error_rx) = watch::channel(None);
        let (stopped_tx, stopped_rx) = watch::channel(false);
        let compute = runtime.compute().clone();
        // Keep stop supervision on primary so control commands remain responsive
        // when compute is saturated, while polling query batches on compute.
        runtime.primary().spawn(async move {
            Self::run(signal_rx, error_tx, stopped_tx, stream, compute).await;
        });
        Self {
            name,
            info,
            error: error_rx,
            stopped: stopped_rx,
            signal: Some(signal_tx),
            awaitable: true,
        }
    }

    pub fn status(&self) -> StreamingQueryStatus {
        let stopped = *self.stopped.borrow();
        let default_message = if stopped {
            "The query is not active"
        } else {
            "The query is active"
        };
        StreamingQueryStatus {
            name: self.name.clone(),
            message: self
                .error
                .borrow()
                .as_ref()
                .map(|x| x.message().to_string())
                .unwrap_or_else(|| default_message.to_string()),
            is_active: !stopped,
        }
    }

    async fn run(
        mut signal: oneshot::Receiver<()>,
        error: watch::Sender<Option<SparkThrowable>>,
        stopped: watch::Sender<bool>,
        mut stream: SendableRecordBatchStream,
        compute: Handle,
    ) {
        if !matches!(signal.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
            drop(stream);
            let _ = stopped.send(true);
            return;
        }
        let error = Arc::new(error);
        let task_error = Arc::clone(&error);
        let mut task = compute.spawn_abortable(async move {
            while let Some(x) = stream.next().await {
                match x {
                    Ok(_) => {}
                    Err(e) => {
                        let cause = CommonErrorCause::new::<PyErrExtractor>(&e);
                        let _ = task_error.send(Some(cause.into()));
                    }
                }
            }
        });
        tokio::select! {
            _ = signal => {
                task.abort();
                if let Err(e) = task.await
                    && !e.is_cancelled()
                {
                    let cause =
                        CommonErrorCause::Internal(format!("streaming query task failed: {e}"));
                    let _ = error.send(Some(cause.into()));
                }
            }
            result = &mut task => {
                if let Err(e) = result {
                    let cause =
                        CommonErrorCause::Internal(format!("streaming query task failed: {e}"));
                    let _ = error.send(Some(cause.into()));
                }
            }
        }
        let _ = stopped.send(true);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamingQueryId {
    pub query_id: String,
    pub run_id: String,
}

impl From<connect::StreamingQueryInstanceId> for StreamingQueryId {
    fn from(value: connect::StreamingQueryInstanceId) -> Self {
        Self {
            query_id: value.id,
            run_id: value.run_id,
        }
    }
}

impl From<StreamingQueryId> for connect::StreamingQueryInstanceId {
    fn from(value: StreamingQueryId) -> Self {
        Self {
            id: value.query_id,
            run_id: value.run_id,
        }
    }
}

pub struct StreamingQueryManager {
    queries: HashMap<StreamingQueryId, StreamingQuery>,
}

impl StreamingQueryManager {
    pub fn new() -> Self {
        Self {
            queries: HashMap::new(),
        }
    }

    pub fn add_query(&mut self, id: StreamingQueryId, query: StreamingQuery) {
        self.queries.insert(id, query);
    }

    pub fn stop_query(&mut self, id: &StreamingQueryId) -> SparkResult<StreamingQueryAwaitHandle> {
        let Some(query) = self.queries.get_mut(id) else {
            return Err(SparkError::invalid(format!(
                "streaming query not found: {id:?}"
            )));
        };
        if let Some(signal) = query.signal.take() {
            let _ = signal.send(());
        };
        Ok(StreamingQueryAwaitHandle {
            stopped: query.stopped.clone(),
        })
    }

    pub fn explain_query(&self, id: &StreamingQueryId, extended: bool) -> SparkResult<String> {
        let Some(query) = self.queries.get(id) else {
            return Err(SparkError::invalid(format!(
                "streaming query not found: {id:?}"
            )));
        };
        let mut result = String::new();
        let mut write = |kind: &'static str, t: &PlanType| {
            for item in query.info.iter() {
                if &item.plan_type == t {
                    result.push_str("== ");
                    result.push_str(kind);
                    result.push_str(" ==\n");
                    result.push_str(item.plan.trim_end_matches('\n'));
                    result.push_str("\n\n");
                }
            }
        };
        if extended {
            write("Initial Logical Plan", &PlanType::InitialLogicalPlan);
            write("Final Logical Plan", &PlanType::FinalLogicalPlan);
        }
        write("Final Physical Plan", &PlanType::FinalPhysicalPlan);
        Ok(result)
    }

    pub fn get_query_status(&self, id: &StreamingQueryId) -> SparkResult<StreamingQueryStatus> {
        let Some(query) = self.queries.get(id) else {
            return Err(SparkError::invalid(format!(
                "streaming query not found: {id:?}"
            )));
        };
        Ok(query.status())
    }

    pub fn get_query_error(&self, id: &StreamingQueryId) -> SparkResult<Option<SparkThrowable>> {
        let Some(query) = self.queries.get(id) else {
            return Err(SparkError::invalid(format!(
                "streaming query not found: {id:?}"
            )));
        };
        Ok(query.error.borrow().clone())
    }

    pub fn find_query_by_query_id(
        &self,
        query_id: &str,
    ) -> SparkResult<(StreamingQueryId, StreamingQueryStatus)> {
        for (id, query) in self.queries.iter() {
            if id.query_id == query_id {
                return Ok((id.clone(), query.status()));
            }
        }
        Err(SparkError::invalid(format!(
            "streaming query not found by query id: {query_id}"
        )))
    }

    pub fn list_active_queries(&self) -> Vec<(StreamingQueryId, StreamingQueryStatus)> {
        self.queries
            .iter()
            .filter_map(|(id, query)| {
                if !*query.stopped.borrow() {
                    Some((id.clone(), query.status()))
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn await_query(
        &self,
        id: &StreamingQueryId,
    ) -> SparkResult<Option<StreamingQueryAwaitHandle>> {
        let Some(query) = self.queries.get(id) else {
            return Err(SparkError::invalid(format!(
                "streaming query not found: {id:?}"
            )));
        };
        if !query.awaitable {
            Ok(None)
        } else {
            let stopped = query.stopped.clone();
            Ok(Some(StreamingQueryAwaitHandle { stopped }))
        }
    }

    pub fn await_queries(&self) -> SparkResult<StreamingQueryAwaitHandleSet> {
        let mut handles = Vec::new();
        for query in self.queries.values() {
            if query.awaitable {
                handles.push(StreamingQueryAwaitHandle {
                    stopped: query.stopped.clone(),
                });
            }
        }
        Ok(StreamingQueryAwaitHandleSet::new(handles))
    }

    pub fn reset_stopped_queries(&mut self) {
        for query in self.queries.values_mut() {
            if *query.stopped.borrow() {
                query.awaitable = false;
            }
        }
    }
}

pub struct StreamingQueryStatus {
    pub name: String,
    pub message: String,
    pub is_active: bool,
}

pub fn timeout_millis(value: i64) -> SparkResult<Duration> {
    if value < 0 {
        return Err(SparkError::invalid(format!(
            "invalid timeout value: {value}"
        )));
    }
    Ok(Duration::from_millis(value as u64))
}

pub struct StreamingQueryAwaitHandle {
    stopped: watch::Receiver<bool>,
}

impl StreamingQueryAwaitHandle {
    async fn wait(mut self) -> () {
        // We ignore the receiver error since the streaming query must have been
        // terminated in that case.
        let _ = self.stopped.wait_for(|x| *x).await;
    }

    pub async fn terminated(self, timeout: Option<Duration>) -> SparkResult<bool> {
        if let Some(timeout) = timeout {
            match tokio::time::timeout(timeout, self.wait()).await {
                Ok(()) => Ok(true),
                Err(_) => Ok(false),
            }
        } else {
            self.wait().await;
            Ok(true)
        }
    }
}

pub struct StreamingQueryAwaitHandleSet {
    handles: Vec<StreamingQueryAwaitHandle>,
}

impl StreamingQueryAwaitHandleSet {
    pub fn new(handles: Vec<StreamingQueryAwaitHandle>) -> Self {
        Self { handles }
    }

    pub async fn any_terminated(self, timeout: Option<Duration>) -> SparkResult<bool> {
        let mut join_set = tokio::task::JoinSet::new();
        for handle in self.handles {
            join_set.spawn(handle.wait());
        }
        let next = async move {
            match join_set.join_next().await {
                Some(Ok(())) => Ok(true),
                Some(Err(e)) => Err(SparkError::internal(format!(
                    "failed to await any termination for streaming queries: {e}"
                ))),
                None => Ok(false),
            }
        };
        if let Some(timeout) = timeout {
            tokio::time::timeout(timeout, next)
                .await
                .unwrap_or_else(|_| Ok(false))
        } else {
            next.await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};

    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::Stream;
    use tokio::runtime::Builder;

    use super::*;

    struct ProbeStream {
        polled: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
        on_poll: Option<Box<dyn FnOnce() + Send>>,
    }

    impl Stream for ProbeStream {
        type Item = datafusion::common::Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.polled.store(true, Ordering::SeqCst);
            if let Some(on_poll) = self.on_poll.take() {
                on_poll();
            }
            Poll::Pending
        }
    }

    impl Drop for ProbeStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    fn probe_stream(
        polled: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
        on_poll: Option<Box<dyn FnOnce() + Send>>,
    ) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            ProbeStream {
                polled,
                dropped,
                on_poll,
            },
        ))
    }

    #[test]
    fn stop_aborts_consumer_on_primary_and_waits_for_exit() -> Result<(), Box<dyn std::error::Error>>
    {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let busy = compute.spawn(async move {
            let _ = started.send(());
            blocked.recv_timeout(Duration::from_secs(10))
        });
        primary.block_on(ready)?;

        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(Arc::clone(&polled), Arc::clone(&dropped), None);
        let id = StreamingQueryId {
            query_id: "q1".to_string(),
            run_id: "r1".to_string(),
        };
        let mut manager = StreamingQueryManager::new();
        manager.add_query(
            id.clone(),
            StreamingQuery::new("test".to_string(), vec![], stream, &runtime),
        );

        primary.block_on(async {
            // On a current-thread runtime, yielding lets the supervisor spawn the consumer
            // onto the saturated compute runtime and enter `select!`.
            tokio::task::yield_now().await;
            manager.stop_query(&id)?;
            tokio::task::yield_now().await;
            let await_handle = manager
                .await_query(&id)?
                .ok_or("expected await handle for active streaming query")?;
            assert!(
                !await_handle
                    .terminated(Some(Duration::from_millis(50)))
                    .await?
            );
            assert!(manager.get_query_status(&id)?.is_active);
            assert!(!dropped.load(Ordering::SeqCst));

            release.send(())?;
            busy.await??;

            let await_handle = manager
                .await_query(&id)?
                .ok_or("expected await handle for stopping streaming query")?;
            let terminated =
                tokio::time::timeout(Duration::from_secs(5), await_handle.terminated(None))
                    .await??;
            assert!(terminated);
            assert!(!manager.get_query_status(&id)?.is_active);
            assert!(dropped.load(Ordering::SeqCst));
            assert!(!polled.load(Ordering::SeqCst));
            Ok(())
        })
    }

    #[test]
    fn stop_waits_for_in_flight_poll_before_publishing_termination()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());

        let (poll_started_tx, poll_started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(
            Arc::clone(&polled),
            Arc::clone(&dropped),
            Some(Box::new(move || {
                let _ = poll_started_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(10));
            })),
        );
        let id = StreamingQueryId {
            query_id: "q2".to_string(),
            run_id: "r2".to_string(),
        };
        let mut manager = StreamingQueryManager::new();
        manager.add_query(
            id.clone(),
            StreamingQuery::new("test".to_string(), vec![], stream, &runtime),
        );

        primary.block_on(async {
            poll_started_rx.await?;
            manager.stop_query(&id)?;
            tokio::task::yield_now().await;
            let await_handle = manager
                .await_query(&id)?
                .ok_or("expected await handle for active streaming query")?;
            assert!(
                !await_handle
                    .terminated(Some(Duration::from_millis(50)))
                    .await?
            );
            assert!(manager.get_query_status(&id)?.is_active);
            assert!(!dropped.load(Ordering::SeqCst));

            release_tx.send(())?;

            let await_handle = manager
                .await_query(&id)?
                .ok_or("expected await handle for stopping streaming query")?;
            let terminated =
                tokio::time::timeout(Duration::from_secs(5), await_handle.terminated(None))
                    .await??;
            assert!(terminated);
            assert!(!manager.get_query_status(&id)?.is_active);
            assert!(polled.load(Ordering::SeqCst));
            assert!(dropped.load(Ordering::SeqCst));
            Ok(())
        })
    }

    #[test]
    fn stop_before_consumer_spawn_skips_compute() -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let busy = compute.spawn(async move {
            let _ = started.send(());
            blocked.recv_timeout(Duration::from_secs(10))
        });
        primary.block_on(ready)?;

        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(Arc::clone(&polled), Arc::clone(&dropped), None);
        let id = StreamingQueryId {
            query_id: "q3".to_string(),
            run_id: "r3".to_string(),
        };
        let mut manager = StreamingQueryManager::new();
        manager.add_query(
            id.clone(),
            StreamingQuery::new("test".to_string(), vec![], stream, &runtime),
        );
        // Stop before `primary.block_on` polls `StreamingQuery::run`.
        manager.stop_query(&id)?;

        primary.block_on(async {
            let await_handle = manager
                .await_query(&id)?
                .ok_or("expected await handle for streaming query")?;
            let terminated =
                tokio::time::timeout(Duration::from_secs(5), await_handle.terminated(None))
                    .await??;
            assert!(terminated);
            assert!(!manager.get_query_status(&id)?.is_active);
            assert!(dropped.load(Ordering::SeqCst));
            assert!(!polled.load(Ordering::SeqCst));
            release.send(())?;
            busy.await??;
            Ok(())
        })
    }

    #[test]
    fn stop_preserves_in_flight_panic() -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());

        let (poll_started_tx, poll_started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(
            Arc::clone(&polled),
            Arc::clone(&dropped),
            Some(Box::new(move || {
                let _ = poll_started_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(10));
                std::panic::resume_unwind(Box::new("streaming in-flight panic"));
            })),
        );
        let id = StreamingQueryId {
            query_id: "q4".to_string(),
            run_id: "r4".to_string(),
        };
        let mut manager = StreamingQueryManager::new();
        manager.add_query(
            id.clone(),
            StreamingQuery::new("test".to_string(), vec![], stream, &runtime),
        );

        primary.block_on(async {
            poll_started_rx.await?;
            manager.stop_query(&id)?;
            tokio::task::yield_now().await;
            release_tx.send(())?;

            let await_handle = manager
                .await_query(&id)?
                .ok_or("expected await handle for stopping streaming query")?;
            let terminated =
                tokio::time::timeout(Duration::from_secs(5), await_handle.terminated(None))
                    .await??;
            assert!(terminated);
            assert!(!manager.get_query_status(&id)?.is_active);
            let error = manager
                .get_query_error(&id)?
                .ok_or("expected streaming query panic error")?;
            assert!(error.message().contains("streaming in-flight panic"));
            assert!(dropped.load(Ordering::SeqCst));
            Ok(())
        })
    }

    #[test]
    fn stop_handle_waits_for_inactive_and_supports_repeated_stop()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());

        let (poll_started_tx, poll_started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(
            Arc::clone(&polled),
            Arc::clone(&dropped),
            Some(Box::new(move || {
                let _ = poll_started_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(10));
            })),
        );
        let id = StreamingQueryId {
            query_id: "q5".to_string(),
            run_id: "r5".to_string(),
        };
        let mut manager = StreamingQueryManager::new();
        manager.add_query(
            id.clone(),
            StreamingQuery::new("test".to_string(), vec![], stream, &runtime),
        );

        primary.block_on(async {
            poll_started_rx.await?;
            let first_handle = manager.stop_query(&id)?;
            let second_handle = manager.stop_query(&id)?;
            tokio::task::yield_now().await;
            assert!(
                manager
                    .list_active_queries()
                    .iter()
                    .any(|(active_id, _)| active_id == &id)
            );

            release_tx.send(())?;

            let terminated =
                tokio::time::timeout(Duration::from_secs(5), first_handle.terminated(None))
                    .await??;
            assert!(terminated);
            let terminated =
                tokio::time::timeout(Duration::from_secs(5), second_handle.terminated(None))
                    .await??;
            assert!(terminated);
            assert!(
                manager
                    .list_active_queries()
                    .iter()
                    .all(|(active_id, _)| active_id != &id)
            );
            assert!(!manager.get_query_status(&id)?.is_active);

            manager.reset_stopped_queries();
            let third_handle = manager.stop_query(&id)?;
            let terminated =
                tokio::time::timeout(Duration::from_secs(5), third_handle.terminated(None))
                    .await??;
            assert!(terminated);
            Ok(())
        })
    }
}
