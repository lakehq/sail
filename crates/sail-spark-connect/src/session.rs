// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use datafusion::common::{Result, internal_datafusion_err};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::StringifiedPlan;
use sail_common::runtime::RuntimeHandle;
use sail_common::utils::datetime::get_system_timezone;
use sail_common_datafusion::extension::SessionExtension;
use sail_common_datafusion::session::config::SessionConfigProvider;
use sail_plan::config::PlanConfig;
use tokio::runtime::Handle;
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::config::{ConfigKeyValue, SparkRuntimeConfig};
use crate::error::{InvalidHandle, SparkError, SparkResult, SparkThrowable};
use crate::executor::Executor;
use crate::spark::config::SparkConfigKey;
use crate::streaming::{
    StreamingQuery, StreamingQueryAwaitHandle, StreamingQueryAwaitHandleSet, StreamingQueryId,
    StreamingQueryManager, StreamingQueryStatus,
};

#[derive(Debug, Clone)]
pub(crate) struct SparkSessionOptions {
    pub execution_heartbeat_interval: Duration,
    pub execution_detached_timeout: Option<String>,
    /// The Sail `parquet.binary_as_string` option, which applies while
    /// `spark.sql.parquet.binaryAsString` is unset in a session without `InitialConfigOptions`
    /// attached.
    pub parquet_binary_as_string: bool,
}

/// A Spark session extension to the DataFusion [`SessionContext`].
///
/// [`SessionContext`]: datafusion::prelude::SessionContext
pub(crate) struct SparkSession {
    server_session_id: String,
    session_id: String,
    user_id: String,
    options: SparkSessionOptions,
    state: Mutex<SparkSessionState>,
}

impl Debug for SparkSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SparkSession")
            .field("server_session_id", &self.server_session_id)
            .field("session_id", &self.session_id)
            .field("user_id", &self.user_id)
            .field("options", &self.options)
            .finish()
    }
}

impl SessionExtension for SparkSession {
    fn name() -> &'static str {
        "spark session"
    }
}

impl SessionConfigProvider for SparkSession {
    fn get_options(&self, keys: &[&str]) -> Result<Vec<Option<String>>> {
        let state = self
            .state
            .lock()
            .map_err(|e| internal_datafusion_err!("{e}"))?;
        Ok(keys
            .iter()
            .map(|key| state.config.get_option(key).map(str::to_owned))
            .collect())
    }

    fn get_options_with_prefix(&self, prefix: &str) -> Result<BTreeMap<String, String>> {
        let state = self
            .state
            .lock()
            .map_err(|e| internal_datafusion_err!("{e}"))?;
        Ok(state
            .config
            .get_all(Some(prefix))
            .map_err(|e| internal_datafusion_err!("{e}"))?
            .into_iter()
            .filter_map(|ConfigKeyValue { key, value }| Some((key, value?)))
            .collect())
    }
}

impl SparkSession {
    pub(crate) fn try_new(
        server_session_id: String,
        session_id: String,
        user_id: String,
        options: SparkSessionOptions,
    ) -> SparkResult<Self> {
        let extension = Self {
            server_session_id,
            session_id,
            user_id,
            state: Mutex::new(SparkSessionState::try_new(&options)?),
            options,
        };
        extension.set_config(vec![ConfigKeyValue {
            key: SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE.to_string(),
            value: Some(get_system_timezone()?),
        }])?;
        Ok(extension)
    }

    pub(crate) fn server_session_id(&self) -> &str {
        &self.server_session_id
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }

    pub(crate) fn user_id(&self) -> &str {
        &self.user_id
    }

    pub(crate) fn options(&self) -> &SparkSessionOptions {
        &self.options
    }

    pub(crate) fn plan_config(&self) -> SparkResult<Arc<PlanConfig>> {
        let state = self.state.lock()?;
        let mut config = PlanConfig::try_from(&state.config)?;
        config.session_user_id = self.user_id().to_string();
        Ok(Arc::new(config))
    }

    pub(crate) fn get_config(&self, keys: Vec<String>) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        keys.into_iter()
            .map(|key| {
                let value = state.config.get(&key)?.map(|v| v.to_string());
                Ok(ConfigKeyValue { key, value })
            })
            .collect::<SparkResult<Vec<_>>>()
    }

    pub(crate) fn get_config_option(&self, keys: Vec<String>) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        let kv = keys
            .into_iter()
            .map(|key| {
                let value = state.config.get_option(&key).map(|x| x.to_string());
                ConfigKeyValue { key, value }
            })
            .collect();
        Ok(kv)
    }

    pub(crate) fn get_config_with_default(
        &self,
        kv: Vec<ConfigKeyValue>,
    ) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        let kv = kv
            .into_iter()
            .map(|ConfigKeyValue { key, value }| {
                let value = state
                    .config
                    .get_with_default(&key, value.as_deref())
                    .map(|x| x.to_string());
                ConfigKeyValue { key, value }
            })
            .collect();
        Ok(kv)
    }

    /// Returns the value set in the session, ignoring the default of the configuration entry.
    pub(crate) fn get_config_if_set(&self, key: &str) -> SparkResult<Option<String>> {
        let state = self.state.lock()?;
        Ok(state
            .config
            .get_with_default(key, None)
            .map(|x| x.to_string()))
    }

    pub(crate) fn set_config(&self, kv: Vec<ConfigKeyValue>) -> SparkResult<()> {
        let mut state = self.state.lock()?;
        for ConfigKeyValue { key, value } in kv {
            if let Some(value) = value {
                state.config.set(key, value)?;
            } else {
                return Err(SparkError::invalid(format!(
                    "value is required for configuration: {key}"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn unset_config(&self, keys: Vec<String>) -> SparkResult<()> {
        self.state.lock()?.config.unset(&keys)
    }

    pub(crate) fn get_all_config(&self, prefix: Option<&str>) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        state.config.get_all(prefix)
    }

    pub(crate) fn add_native_config_key(&self, key: String) -> SparkResult<()> {
        self.state.lock()?.native_config_keys.insert(key);
        Ok(())
    }

    pub(crate) fn remove_native_config_key(&self, key: &str) -> SparkResult<()> {
        self.state.lock()?.native_config_keys.remove(key);
        Ok(())
    }

    pub(crate) fn native_config_keys(&self) -> SparkResult<Vec<String>> {
        Ok(self
            .state
            .lock()?
            .native_config_keys
            .iter()
            .cloned()
            .collect())
    }

    pub(crate) fn get_config_warnings(&self, kv: &[ConfigKeyValue]) -> SparkResult<Vec<String>> {
        let state = self.state.lock()?;
        Ok(state.config.get_warnings(kv))
    }

    pub(crate) fn get_config_warnings_by_keys(&self, keys: &[String]) -> SparkResult<Vec<String>> {
        let state = self.state.lock()?;
        Ok(state.config.get_warnings_by_keys(keys))
    }

    pub(crate) fn is_config_modifiable(&self, key: &str) -> SparkResult<bool> {
        let state = self.state.lock()?;
        Ok(state.config.is_modifiable(key))
    }

    pub(crate) fn add_executor(
        self: &Arc<Self>,
        executor: Arc<Executor>,
        runtime: &RuntimeHandle,
    ) -> SparkResult<ExecutorAttachment> {
        let mut state = self.state.lock()?;
        let id = executor.metadata.operation_id.clone();
        let attachment = ExecutorAttachment::new(self, &executor, runtime);
        state.executors.insert(
            id,
            SessionExecutor {
                executor,
                attachments: 1,
                detached: None,
            },
        );
        Ok(attachment)
    }

    pub(crate) fn get_executor(&self, id: &str) -> SparkResult<Option<Arc<Executor>>> {
        let state = self.state.lock()?;
        Ok(state
            .executors
            .get(id)
            .map(|entry| Arc::clone(&entry.executor)))
    }

    pub(crate) fn reattach_executor(
        self: &Arc<Self>,
        id: &str,
        runtime: &RuntimeHandle,
    ) -> SparkResult<(Arc<Executor>, ExecutorAttachment)> {
        let mut state = self.state.lock()?;
        let entry = state.executors.get_mut(id).ok_or_else(|| {
            SparkError::InvalidHandle(id.to_string(), InvalidHandle::OperationNotFound)
        })?;
        if !entry.executor.metadata.reattachable {
            return Err(SparkError::invalid(format!(
                "operation not reattachable: {id}"
            )));
        }
        entry.attachments += 1;
        entry.detached = None;
        Ok((
            Arc::clone(&entry.executor),
            ExecutorAttachment::new(self, &entry.executor, runtime),
        ))
    }

    fn detach_executor(
        self: &Arc<Self>,
        executor: &Arc<Executor>,
        primary: &Handle,
    ) -> SparkResult<()> {
        let state = &mut *self.state.lock()?;
        let id = executor.metadata.operation_id.as_str();
        let Some(entry) = state
            .executors
            .get_mut(id)
            .filter(|entry| Arc::ptr_eq(&entry.executor, executor))
        else {
            return Ok(());
        };
        entry.attachments -= 1;
        if entry.attachments > 0 {
            return Ok(());
        }
        if !executor.metadata.reattachable {
            state.executors.remove(id);
            return Ok(());
        }
        let _enter = primary.enter();
        let expires_at = Instant::now() + state.detached_executor_timeout;
        let cleanup = state.cleanup.upgrade().unwrap_or_else(|| {
            let task = primary.spawn(Self::cleanup_executors(Arc::downgrade(self), expires_at));
            let cleanup = Arc::new(ExecutorCleanup(task.abort_handle()));
            state.cleanup = Arc::downgrade(&cleanup);
            cleanup
        });
        entry.detached = Some(DetachedExecutor {
            expires_at,
            _cleanup: cleanup,
        });
        Ok(())
    }

    async fn cleanup_executors(session: Weak<Self>, mut deadline: Instant) {
        loop {
            tokio::time::sleep_until(deadline).await;
            let Some(spark) = session.upgrade() else {
                return;
            };
            let Ok(mut state) = spark.state.lock() else {
                return;
            };
            let now = Instant::now();
            let expired = state
                .executors
                .extract_if(|_, entry| entry.detached.as_ref().is_some_and(|d| d.expires_at <= now))
                // Release the cleanup handle before another detach can reuse it.
                .map(|(_, entry)| entry.executor)
                .collect::<Vec<_>>();
            let next = state
                .executors
                .values()
                .filter_map(|entry| entry.detached.as_ref().map(|d| d.expires_at))
                .min();
            drop(state);
            // Dropping buffered responses and paused streams can be expensive.
            drop(expired);
            let Some(next) = next else { return };
            // Batch closely spaced expirations into a single scan.
            deadline = next.max(now + Duration::from_secs(1));
        }
    }

    pub(crate) fn remove_executor(&self, id: &str) -> SparkResult<Option<Arc<Executor>>> {
        let mut state = self.state.lock()?;
        Ok(state.executors.remove(id).map(|entry| entry.executor))
    }

    pub(crate) fn remove_executor_if_same(&self, executor: &Arc<Executor>) -> SparkResult<bool> {
        let mut state = self.state.lock()?;
        let id = executor.metadata.operation_id.as_str();
        if state
            .executors
            .get(id)
            .is_some_and(|entry| Arc::ptr_eq(&entry.executor, executor))
        {
            state.executors.remove(id);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(crate) fn remove_all_executors(&self) -> SparkResult<Vec<Arc<Executor>>> {
        let mut state = self.state.lock()?;
        Ok(state
            .executors
            .drain()
            .map(|(_, entry)| entry.executor)
            .collect())
    }

    pub(crate) fn remove_executors_by_tag(&self, tag: &str) -> SparkResult<Vec<Arc<Executor>>> {
        let mut state = self.state.lock()?;
        Ok(state
            .executors
            .extract_if(|_, entry| entry.executor.metadata.tags.iter().any(|t| t == tag))
            .map(|(_, entry)| entry.executor)
            .collect())
    }

    pub(crate) fn start_streaming_query(
        &self,
        name: String,
        info: Vec<StringifiedPlan>,
        stream: SendableRecordBatchStream,
        runtime: &RuntimeHandle,
    ) -> SparkResult<StreamingQueryId> {
        if !stream.schema().fields().is_empty() {
            return Err(SparkError::invalid(
                "streaming query must write data to a sink",
            ));
        }
        // Here we always generate new query ID and run ID regardless of whether the query
        // is started from a checkpoint. This may be different from the Spark behavior.
        let id = StreamingQueryId {
            query_id: uuid::Uuid::new_v4().to_string(),
            run_id: uuid::Uuid::new_v4().to_string(),
        };
        let mut state = self.state.lock()?;
        let query = StreamingQuery::new(name, info, stream, runtime);
        state.streaming_queries.add_query(id.clone(), query);
        Ok(id)
    }

    pub(crate) fn stop_streaming_query(
        &self,
        id: &StreamingQueryId,
    ) -> SparkResult<StreamingQueryAwaitHandle> {
        let mut state = self.state.lock()?;
        state.streaming_queries.stop_query(id)
    }

    pub(crate) fn explain_streaming_query(
        &self,
        id: &StreamingQueryId,
        extended: bool,
    ) -> SparkResult<String> {
        let state = self.state.lock()?;
        state.streaming_queries.explain_query(id, extended)
    }

    pub(crate) fn get_streaming_query_status(
        &self,
        id: &StreamingQueryId,
    ) -> SparkResult<StreamingQueryStatus> {
        let state = self.state.lock()?;
        state.streaming_queries.get_query_status(id)
    }

    pub(crate) fn get_streaming_query_exception(
        &self,
        id: &StreamingQueryId,
    ) -> SparkResult<Option<SparkThrowable>> {
        let state = self.state.lock()?;
        state.streaming_queries.get_query_error(id)
    }

    pub(crate) fn await_streaming_query(
        &self,
        id: &StreamingQueryId,
    ) -> SparkResult<Option<StreamingQueryAwaitHandle>> {
        let state = self.state.lock()?;
        state.streaming_queries.await_query(id)
    }

    pub(crate) fn await_streaming_queries(&self) -> SparkResult<StreamingQueryAwaitHandleSet> {
        let state = self.state.lock()?;
        state.streaming_queries.await_queries()
    }

    pub(crate) fn list_active_streaming_queries(
        &self,
    ) -> SparkResult<Vec<(StreamingQueryId, StreamingQueryStatus)>> {
        let state = self.state.lock()?;
        Ok(state.streaming_queries.list_active_queries())
    }

    pub(crate) fn find_streaming_query_by_query_id(
        &self,
        query_id: &str,
    ) -> SparkResult<(StreamingQueryId, StreamingQueryStatus)> {
        let state = self.state.lock()?;
        state.streaming_queries.find_query_by_query_id(query_id)
    }

    pub(crate) fn reset_terminated_streaming_queries(&self) -> SparkResult<()> {
        let mut state = self.state.lock()?;
        state.streaming_queries.reset_stopped_queries();
        Ok(())
    }
}

struct SessionExecutor {
    executor: Arc<Executor>,
    attachments: usize,
    detached: Option<DetachedExecutor>,
}

struct DetachedExecutor {
    expires_at: Instant,
    _cleanup: Arc<ExecutorCleanup>,
}

// Only detached executors own the shared timer. Reattaching or removing the last
// one cancels the wait, including when the whole session is dropped.
struct ExecutorCleanup(AbortHandle);

impl Drop for ExecutorCleanup {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Keeps the operation available until the last response stream closes, including
/// when a reattachment overlaps the previous RPC.
pub(crate) struct ExecutorAttachment {
    session: Weak<SparkSession>,
    executor: Weak<Executor>,
    primary: Handle,
}

impl ExecutorAttachment {
    fn new(session: &Arc<SparkSession>, executor: &Arc<Executor>, runtime: &RuntimeHandle) -> Self {
        Self {
            session: Arc::downgrade(session),
            executor: Arc::downgrade(executor),
            primary: runtime.primary().clone(),
        }
    }
}

impl Drop for ExecutorAttachment {
    fn drop(&mut self) {
        if let (Some(session), Some(executor)) = (self.session.upgrade(), self.executor.upgrade()) {
            let _ = session.detach_executor(&executor, &self.primary);
        }
    }
}

struct SparkSessionState {
    config: SparkRuntimeConfig,
    detached_executor_timeout: Duration,
    native_config_keys: BTreeSet<String>,
    executors: HashMap<String, SessionExecutor>,
    cleanup: Weak<ExecutorCleanup>,
    streaming_queries: StreamingQueryManager,
}

impl SparkSessionState {
    fn try_new(options: &SparkSessionOptions) -> SparkResult<Self> {
        let config = SparkRuntimeConfig::try_new(options.execution_detached_timeout.as_deref())?;
        Ok(Self {
            detached_executor_timeout: config.detached_executor_timeout()?,
            config,
            native_config_keys: BTreeSet::new(),
            executors: HashMap::new(),
            cleanup: Weak::new(),
            streaming_queries: StreamingQueryManager::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::{ExecutorMetadata, ExecutorOutput};

    const DEFAULT_TIMEOUT: Duration = Duration::from_secs(300);

    fn session(timeout: Option<&str>) -> SparkResult<Arc<SparkSession>> {
        pyo3::Python::initialize();
        Ok(Arc::new(SparkSession::try_new(
            "server".into(),
            "session".into(),
            "user".into(),
            SparkSessionOptions {
                execution_heartbeat_interval: Duration::from_secs(15),
                execution_detached_timeout: timeout.map(str::to_owned),
                parquet_binary_as_string: false,
            },
        )?))
    }

    fn completed(id: &str, reattachable: bool) -> Arc<Executor> {
        Arc::new(Executor::completed(
            ExecutorMetadata {
                operation_id: id.into(),
                tags: vec![],
                reattachable,
            },
            vec![ExecutorOutput::complete()],
        ))
    }

    #[tokio::test(start_paused = true)]
    async fn only_detached_executors_expire() -> SparkResult<()> {
        let runtime = RuntimeHandle::current();
        let session = session(None)?;
        let first = session.add_executor(completed("a", true), &runtime)?;
        let second = session.reattach_executor("a", &runtime)?;
        drop(first);
        drop(session.add_executor(completed("b", true), &runtime)?);
        tokio::time::sleep(DEFAULT_TIMEOUT + Duration::from_secs(1)).await;
        assert!(session.get_executor("a")?.is_some());
        assert!(session.get_executor("b")?.is_none());

        drop(second);
        tokio::time::sleep(DEFAULT_TIMEOUT / 2).await;
        drop(session.reattach_executor("a", &runtime)?);
        tokio::time::sleep(DEFAULT_TIMEOUT / 2 + Duration::from_secs(1)).await;
        assert!(session.get_executor("a")?.is_some());
        tokio::time::sleep(DEFAULT_TIMEOUT / 2).await;
        assert!(session.get_executor("a")?.is_none());
        Ok(())
    }

    fn cleanup_task(session: &SparkSession) -> SparkResult<AbortHandle> {
        let state = session.state.lock()?;
        let cleanup = state
            .cleanup
            .upgrade()
            .ok_or_else(|| SparkError::internal("missing cleanup task"))?;
        Ok(cleanup.0.clone())
    }

    #[tokio::test(start_paused = true)]
    async fn release_cancels_cleanup_only_after_the_last_detached_executor() -> SparkResult<()> {
        let runtime = RuntimeHandle::current();
        let session = session(None)?;
        let active = session.add_executor(completed("active", true), &runtime)?;
        let a = completed("a", true);
        let b = completed("b", true);
        drop(session.add_executor(Arc::clone(&a), &runtime)?);
        let task = cleanup_task(&session)?;
        drop(session.add_executor(Arc::clone(&b), &runtime)?);
        assert_eq!(task.id(), cleanup_task(&session)?.id());
        tokio::time::sleep(Duration::from_secs(1)).await;

        assert!(session.remove_executor_if_same(&a)?);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!task.is_finished());
        assert!(session.remove_executor_if_same(&b)?);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(task.is_finished());

        drop(active);
        tokio::time::sleep(DEFAULT_TIMEOUT + Duration::from_secs(1)).await;
        assert!(session.get_executor("active")?.is_none());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn reattach_and_session_drop_cancel_cleanup() -> SparkResult<()> {
        let runtime = RuntimeHandle::current();
        let session = session(None)?;
        drop(session.add_executor(completed("a", true), &runtime)?);
        let first = cleanup_task(&session)?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let attached = session.reattach_executor("a", &runtime)?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(first.is_finished());

        drop(attached);
        let second = cleanup_task(&session)?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!second.is_finished());
        drop(session);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(second.is_finished());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn detached_executor_uses_server_timeout() -> SparkResult<()> {
        let session = session(Some("250ms"))?;
        let runtime = RuntimeHandle::current();
        drop(session.add_executor(completed("a", true), &runtime)?);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(session.get_executor("a")?.is_some());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(session.get_executor("a")?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn detach_only_removes_the_matching_non_reattachable_executor() -> SparkResult<()> {
        let runtime = RuntimeHandle::current();
        let session = session(None)?;
        let original = completed("a", false);
        let previous = session.add_executor(Arc::clone(&original), &runtime)?;
        let current = session.add_executor(completed("a", false), &runtime)?;
        drop(previous);
        assert!(session.get_executor("a")?.is_some());
        drop(current);
        assert!(session.get_executor("a")?.is_none());
        Ok(())
    }

    #[test]
    fn detached_executors_expire_while_compute_is_blocked() -> Result<(), Box<dyn std::error::Error>>
    {
        let primary = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?;
        let compute = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        let session = session(None)?;

        let attachment = {
            let session = Arc::clone(&session);
            let runtime = runtime.clone();
            compute.block_on(async move { session.add_executor(completed("a", true), &runtime) })?
        };

        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let busy = compute.spawn(async move {
            let _ = started.send(());
            blocked.recv_timeout(Duration::from_secs(10))
        });
        primary.block_on(ready)?;

        let expired = primary.block_on(async {
            drop(attachment);
            tokio::time::sleep(DEFAULT_TIMEOUT + Duration::from_secs(1)).await;
            session.get_executor("a").map(|executor| executor.is_none())
        })?;
        release.send(())?;
        primary.block_on(busy)??;
        assert!(expired);
        Ok(())
    }
}
