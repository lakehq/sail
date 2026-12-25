// SPDX-License-Identifier: Apache-2.0

//! The driver session settings shipped with each job to workers.
//!
//! A job runs with the settings of the driver session at the time the job was submitted. Tasks
//! that run on the driver use that session directly (with cluster constraints reapplied). Tasks
//! that run on a worker get a task context that the worker builds from these settings once per job
//! (see [`create_job_context_with_storage`]).

use std::collections::{BTreeMap, HashMap};
use std::mem::DropGuard;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

use datafusion::common::config::{ConfigField, ConfigOptions, ParquetOptions};
use datafusion::common::{Result, internal_datafusion_err, internal_err};
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use log::warn;
use prost::Message;
use sail_common::runtime::{HandleExt, RuntimeHandle};
use sail_common_datafusion::session::config::builtin_config_entries;
use sail_common_datafusion::session::multipart::MultipartStoreProvider;
use sail_common_datafusion::session::time_zone::{
    QueryStartTimestamp, insert_spark_session_time_zone, query_start, set_query_start,
    spark_session_time_zone,
};
use sail_object_store::{
    DynamicObjectStoreRegistry, FailedNotIssuedRoute, SessionStorageCredentialFetch, StorageRoutes,
    VendedObjectStores, VendedRegistryTarget,
};
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::time::Instant;

use crate::driver::DriverClient;
use crate::error::{ExecutionError, ExecutionResult};
use crate::job_runner::apply_cluster_constraints;
use crate::worker::r#gen::{JobSession, QueryStartTimestamp as ProtoQueryStartTimestamp};

const DATAFUSION_PREFIX: &str = "datafusion.";
const PARQUET_PREFIX: &str = "datafusion.execution.parquet.";

const CREDENTIAL_FETCH_MAX_ATTEMPTS: usize = 5;
const CREDENTIAL_FETCH_INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const CREDENTIAL_FETCH_MAX_BACKOFF: Duration = Duration::from_secs(2);
const CREDENTIAL_FETCH_BUDGET: Duration = Duration::from_secs(30);

const FAILED_ROUTES_FLUSH_MAX_ATTEMPTS: usize = 3;
const FAILED_ROUTES_FLUSH_INITIAL_BACKOFF: Duration = Duration::from_millis(50);
const FAILED_ROUTES_FLUSH_MAX_BACKOFF: Duration = Duration::from_millis(500);
const FAILED_ROUTES_FLUSH_BUDGET: Duration = Duration::from_secs(4);

/// The value of each built-in DataFusion option in its default configuration.
static DEFAULT_ENTRIES: LazyLock<BTreeMap<String, Option<String>>> =
    LazyLock::new(|| builtin_config_entries(&ConfigOptions::default()));

/// Non-Parquet built-in options whose DataFusion default is `Some(...)` and that cannot be
/// cleared via `ConfigField::set` or `ConfigField::reset`.
enum ClearableFormatOption {
    Date,
    Datetime,
    Timestamp,
    Time,
}

impl ClearableFormatOption {
    fn parse(key: &str) -> Result<Self> {
        match key {
            "datafusion.format.date_format" => Ok(Self::Date),
            "datafusion.format.datetime_format" => Ok(Self::Datetime),
            "datafusion.format.timestamp_format" => Ok(Self::Timestamp),
            "datafusion.format.time_format" => Ok(Self::Time),
            _ => internal_err!("cannot ship the unset session option {key} to workers"),
        }
    }

    fn clear(self, options: &mut ConfigOptions) {
        match self {
            Self::Date => options.format.date_format = None,
            Self::Datetime => options.format.datetime_format = None,
            Self::Timestamp => options.format.timestamp_format = None,
            Self::Time => options.format.time_format = None,
        }
    }
}

impl JobSession {
    /// Captures the settings of a driver session.
    ///
    /// Only built-in `datafusion.*` options that differ from the DataFusion defaults are captured
    /// by key, since the worker applies them on top of the defaults. Non-Parquet options whose
    /// defaults are set (`Some`) and that were cleared to `None` are recorded in `unset_options`.
    /// The Parquet options are captured as a whole via protobuf. The `SparkSessionTimeZone`
    /// extension (when present on the session) is captured separately in `spark_time_zone` with
    /// full offset precision without conflating it with `datafusion.execution.time_zone`. Other
    /// configuration extensions are not visited or shipped.
    pub(crate) fn capture(options: &ConfigOptions) -> Result<Self> {
        let mut values = HashMap::new();
        let mut unset_options = Vec::new();
        for (key, value) in builtin_config_entries(options) {
            if key.starts_with(PARQUET_PREFIX) {
                continue;
            }
            if DEFAULT_ENTRIES.get(&key) == Some(&value) {
                continue;
            }
            match value {
                Some(value) => {
                    values.insert(key, value);
                }
                None => {
                    ClearableFormatOption::parse(&key)?;
                    unset_options.push(key);
                }
            }
        }
        let parquet = gen_datafusion_common::ParquetOptions::try_from(&options.execution.parquet)?
            .encode_to_vec();
        Ok(Self {
            options: values,
            parquet,
            spark_time_zone: spark_session_time_zone(options).map(ToString::to_string),
            unset_options,
            query_start: query_start(options).map(|ts| ProtoQueryStartTimestamp {
                utc_secs: ts.utc_secs(),
                subsec_nanos: ts.subsec_nanos(),
            }),
        })
    }

    /// Returns the options of the driver session.
    pub(crate) fn config_options(&self) -> Result<ConfigOptions> {
        let mut options = ConfigOptions::default();
        if let Some(time_zone) = &self.spark_time_zone {
            insert_spark_session_time_zone(&mut options, time_zone)?;
        }
        if let Some(ts) = &self.query_start {
            let query_start = QueryStartTimestamp::try_new(ts.utc_secs, ts.subsec_nanos)?;
            set_query_start(&mut options, query_start);
        }
        for (key, value) in &self.options {
            let Some(field) = key.strip_prefix(DATAFUSION_PREFIX) else {
                return internal_err!("invalid session option from the driver: {key}");
            };
            // Set the field itself rather than calling `ConfigOptions::set`, which expands
            // some keys to several fields.
            ConfigField::set(&mut options, field, value)
                .map_err(|e| e.context(format!("cannot apply session option {key}")))?;
        }
        for key in &self.unset_options {
            ClearableFormatOption::parse(key)?.clear(&mut options);
        }
        let parquet = gen_datafusion_common::ParquetOptions::decode(self.parquet.as_slice())
            .map_err(|e| {
                internal_datafusion_err!("invalid Parquet options from the driver: {e}")
            })?;
        options.execution.parquet = ParquetOptions::try_from(&parquet)?;
        Ok(options)
    }
}

fn is_transient_driver_rpc_error(error: &ExecutionError) -> bool {
    match error {
        ExecutionError::TonicTransportError(_) => true,
        ExecutionError::TonicStatusError(status) => matches!(
            status.code(),
            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::Aborted
        ),
        _ => false,
    }
}

fn format_credential_fetch_error(error: ExecutionError) -> String {
    match error {
        // The message of the driver is not a secret.
        ExecutionError::TonicStatusError(status) => format!(
            "failed to get storage credentials from the driver: {}",
            status.message()
        ),
        error => format!("failed to get storage credentials from the driver: {error}"),
    }
}

/// Builds the callback that fetches temporary storage credentials from the driver,
/// retrying transient transport/gRPC errors within [`CREDENTIAL_FETCH_BUDGET`] while
/// never retrying `PermissionDenied` or `FailedPrecondition`.
fn storage_credential_fetch(
    runtime: RuntimeHandle,
    driver: DriverClient,
) -> SessionStorageCredentialFetch {
    Arc::new(move |request| {
        let runtime = runtime.clone();
        let driver = driver.clone();
        Box::pin(async move {
            let fetch = async move {
                let deadline = Instant::now() + CREDENTIAL_FETCH_BUDGET;
                let mut backoff = CREDENTIAL_FETCH_INITIAL_BACKOFF;
                let mut attempt = 0usize;
                loop {
                    attempt = attempt.saturating_add(1);
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(
                            "failed to get storage credentials from the driver: timed out"
                                .to_string(),
                        );
                    }
                    let result = match tokio::time::timeout(
                        remaining,
                        driver.get_storage_credentials(request.clone()),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => {
                            return Err(
                                "failed to get storage credentials from the driver: timed out"
                                    .to_string(),
                            );
                        }
                    };
                    match result {
                        Ok(credentials) => return Ok(credentials),
                        Err(error)
                            if attempt < CREDENTIAL_FETCH_MAX_ATTEMPTS
                                && is_transient_driver_rpc_error(&error) =>
                        {
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            if remaining.is_zero() {
                                return Err(format_credential_fetch_error(error));
                            }
                            tokio::time::sleep(backoff.min(remaining)).await;
                            backoff = backoff.saturating_mul(2).min(CREDENTIAL_FETCH_MAX_BACKOFF);
                        }
                        Err(error) => return Err(format_credential_fetch_error(error)),
                    }
                }
            };
            match runtime.primary().run(fetch).await {
                Ok(result) => result,
                Err(error) => Err(format!(
                    "failed to get storage credentials from the driver: {error}"
                )),
            }
        })
    })
}

struct PendingFailedRoutes {
    token: Option<Arc<[u8]>>,
    routes: Vec<FailedNotIssuedRoute>,
    in_flight: usize,
}

/// Serializes worker-wide `ReportFailedStorageRoutes` RPCs and buffers drained
/// [`FailedNotIssuedRoute`] entries (preserving each route's original `version`) across
/// transient RPC failures.
struct FailedStorageRoutesFlusher {
    runtime: RuntimeHandle,
    driver: DriverClient,
    pending: Mutex<PendingFailedRoutes>,
    rpc_lock: AsyncMutex<()>,
}

fn merge_failed_routes(
    pending: &mut PendingFailedRoutes,
    token: Arc<[u8]>,
    routes: Vec<FailedNotIssuedRoute>,
) {
    if pending.token.as_ref() != Some(&token) {
        pending.token = Some(token);
        pending.routes.clear();
    }
    for route in routes {
        if !pending.routes.contains(&route) {
            pending.routes.push(route);
        }
    }
}

impl FailedStorageRoutesFlusher {
    fn new(runtime: RuntimeHandle, driver: DriverClient) -> Self {
        Self {
            runtime,
            driver,
            pending: Mutex::new(PendingFailedRoutes {
                token: None,
                routes: Vec::new(),
                in_flight: 0,
            }),
            rpc_lock: AsyncMutex::new(()),
        }
    }

    /// Drains any newly failed `NotIssued` routes from `stores` and, if any routes are
    /// pending or a prior flush is still in flight, spawns a serialized flush barrier
    /// and returns a clonable completion receiver. Returns `None` immediately when no
    /// failed routes are buffered and no flush is in flight.
    fn trigger_flush(
        self: &Arc<Self>,
        stores: Option<Arc<VendedObjectStores>>,
    ) -> Option<watch::Receiver<bool>> {
        let drained = stores
            .as_ref()
            .and_then(|stores| stores.take_failed_not_issued_routes());
        {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((token, routes)) = drained {
                merge_failed_routes(&mut pending, token, routes);
            }
            if pending.routes.is_empty() && pending.in_flight == 0 {
                return None;
            }
            pending.in_flight = pending.in_flight.saturating_add(1);
        }
        let (tx, rx) = watch::channel(false);
        let flusher = Arc::clone(self);
        self.runtime.primary().spawn_detached(async move {
            {
                let _guard = DropGuard::new(Arc::clone(&flusher), |flusher| {
                    let mut pending = flusher
                        .pending
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    pending.in_flight = pending.in_flight.saturating_sub(1);
                });
                flusher.run_serialized_flush(stores).await;
            }
            let _ = tx.send(true);
        });
        Some(rx)
    }

    async fn run_serialized_flush(&self, stores: Option<Arc<VendedObjectStores>>) {
        let _rpc_guard = self.rpc_lock.lock().await;
        let deadline = Instant::now() + FAILED_ROUTES_FLUSH_BUDGET;
        loop {
            if let Some((token, routes)) = stores
                .as_ref()
                .and_then(|stores| stores.take_failed_not_issued_routes())
            {
                let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
                merge_failed_routes(&mut pending, token, routes);
            }
            let batch = {
                let pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
                match (&pending.token, pending.routes.is_empty()) {
                    (Some(token), false) => Some((Arc::clone(token), pending.routes.clone())),
                    _ => None,
                }
            };
            let Some((token, routes)) = batch else {
                break;
            };
            match self.send_with_retry(token, &routes, deadline).await {
                Ok(()) => {
                    let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
                    pending.routes.retain(|route| !routes.contains(route));
                }
                Err(error) if is_transient_driver_rpc_error(&error) => {
                    // Retain buffered routes (preserving original `version`) for retry on the
                    // next flush without blocking task status reporting indefinitely.
                    warn!("failed to report failed storage routes (buffered for retry): {error}");
                    break;
                }
                Err(error) => {
                    warn!("driver rejected failed storage route report: {error}");
                    let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
                    pending.routes.retain(|route| !routes.contains(route));
                    break;
                }
            }
        }
    }

    async fn send_with_retry(
        &self,
        token: Arc<[u8]>,
        routes: &[FailedNotIssuedRoute],
        deadline: Instant,
    ) -> ExecutionResult<()> {
        let mut backoff = FAILED_ROUTES_FLUSH_INITIAL_BACKOFF;
        let mut attempt = 0usize;
        loop {
            attempt = attempt.saturating_add(1);
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ExecutionError::TonicStatusError(
                    tonic::Status::deadline_exceeded("timed out reporting failed storage routes"),
                ));
            }
            let result = match tokio::time::timeout(
                remaining,
                self.driver
                    .report_failed_storage_routes(Arc::clone(&token), routes.to_vec()),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(ExecutionError::TonicStatusError(
                    tonic::Status::deadline_exceeded("timed out reporting failed storage routes"),
                )),
            };
            match result {
                Ok(()) => return Ok(()),
                Err(error)
                    if attempt < FAILED_ROUTES_FLUSH_MAX_ATTEMPTS
                        && is_transient_driver_rpc_error(&error) =>
                {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(error);
                    }
                    tokio::time::sleep(backoff.min(remaining)).await;
                    backoff = backoff
                        .saturating_mul(2)
                        .min(FAILED_ROUTES_FLUSH_MAX_BACKOFF);
                }
                Err(error) => return Err(error),
            }
        }
    }
}

/// Active vended storage binding on a worker for its single bound driver session.
pub(crate) struct WorkerStorageSession {
    stores: Arc<VendedObjectStores>,
    /// Populated only in the fallback path when the base worker `TaskContext` did not
    /// carry a pre-built [`VendedObjectStores`] extension.
    override_env: Option<(Arc<RuntimeEnv>, Arc<MultipartStoreProvider>)>,
}

impl WorkerStorageSession {
    pub(crate) fn runtime_env(&self) -> Option<&Arc<RuntimeEnv>> {
        self.override_env.as_ref().map(|(env, _)| env)
    }
}

/// Storage state on a worker for its single bound driver session.
///
/// Each worker is strictly 1:1 with one driver session. In production (both local-cluster
/// and Kubernetes worker pods), the worker session already owns an isolated
/// `(DynamicObjectStoreRegistry, MultipartStoreProvider, VendedObjectStores)`, so driver
/// routes are applied directly in place. When a test constructs a bare worker context
/// without [`VendedObjectStores`], a clean per-worker fallback environment is built lazily.
pub(crate) struct WorkerStorageState {
    session: Option<WorkerStorageSession>,
    runtime: RuntimeHandle,
    storage_credentials: SessionStorageCredentialFetch,
    flusher: Arc<FailedStorageRoutesFlusher>,
}

impl WorkerStorageState {
    pub(crate) fn new(runtime: RuntimeHandle, driver: DriverClient) -> Self {
        let storage_credentials = storage_credential_fetch(runtime.clone(), driver.clone());
        let flusher = Arc::new(FailedStorageRoutesFlusher::new(runtime.clone(), driver));
        Self {
            session: None,
            runtime,
            storage_credentials,
            flusher,
        }
    }

    /// Applies storage routes from the worker's driver session directly to the worker's
    /// [`VendedObjectStores`] (falling back to a lazy isolated environment only when the
    /// worker context lacks `VendedObjectStores`). Foreign session tokens are rejected by
    /// [`VendedObjectStores::apply_routes`].
    pub(crate) fn apply(
        &mut self,
        worker: &TaskContext,
        routes: &StorageRoutes,
    ) -> ExecutionResult<&WorkerStorageSession> {
        if self.session.is_none() {
            let session = if let Some(stores) = worker
                .session_config()
                .get_extension::<VendedObjectStores>()
            {
                stores.apply_routes(routes, &self.storage_credentials)?;
                WorkerStorageSession {
                    stores,
                    override_env: None,
                }
            } else {
                let registry = Arc::new(DynamicObjectStoreRegistry::new(self.runtime.clone()));
                let stores = Arc::new(VendedObjectStores::new(
                    self.runtime.clone(),
                    VendedRegistryTarget::Dynamic(Arc::clone(&registry)),
                ));
                let multipart = {
                    let registry = Arc::clone(&registry);
                    Arc::new(MultipartStoreProvider::new_for_path(move |url, path| {
                        registry.multipart_store_for_path(url, path)
                    }))
                };
                let runtime_env = RuntimeEnvBuilder::from_runtime_env(&worker.runtime_env())
                    .with_object_store_registry(registry)
                    .build_arc()?;
                stores.apply_routes(routes, &self.storage_credentials)?;
                WorkerStorageSession {
                    stores,
                    override_env: Some((runtime_env, multipart)),
                }
            };
            self.session = Some(session);
        } else if let Some(session) = self.session.as_ref() {
            session
                .stores
                .apply_routes(routes, &self.storage_credentials)?;
        }
        self.session.as_ref().ok_or_else(|| {
            ExecutionError::InternalError(
                "worker storage session missing after initialization".to_string(),
            )
        })
    }

    pub(crate) fn session(&self) -> Option<&WorkerStorageSession> {
        self.session.as_ref()
    }

    pub(crate) fn trigger_failed_routes_flush(&self) -> Option<watch::Receiver<bool>> {
        let stores = self
            .session
            .as_ref()
            .map(|session| Arc::clone(&session.stores));
        self.flusher.trigger_flush(stores)
    }
}

/// Creates the task context of a job on a worker from the options of the driver session that
/// submitted the job, so that tasks on workers run with the same settings as tasks on the driver.
///
/// A setting stays worker-local when it describes the worker process rather than the query:
///
/// * The runtime environment (memory pool, spill and temporary files, object stores and file
///   caches), the session extensions (multipart store provider, shuffle and repartition buffers,
///   Delta table cache), the functions, and the session ID, which scopes cache entries to the
///   object stores of the worker. When the session uses catalog storage credentials,
///   [`WorkerStorageState::apply`] applies driver storage routes in place on the worker's
///   per-worker [`VendedObjectStores`] (already isolated to the worker's single bound driver
///   session), falling back to [`WorkerStorageSession`]'s `override_env` (replacing the runtime
///   environment, [`VendedObjectStores`], and [`MultipartStoreProvider`]) only when the worker's
///   `SessionConfig` lacks [`VendedObjectStores`]. Extensions that only the driver session has
///   (such as the Spark configuration and the catalog manager) do not exist on workers, so
///   operators that run on workers read query settings from the options only. Built-in functions
///   are not reconfigured with the options of the job, so operators must not rely on
///   `ScalarUDFImpl::with_updated_config` on workers.
/// * `datafusion.execution.target_partitions` and `datafusion.execution.planning_concurrency`,
///   which size concurrency to the worker. The partitioning of a task is fixed in its plan.
///   An option whose DataFusion default depends on the host (today those that default to
///   `get_available_parallelism()`) must be kept here too, since the driver ships only the
///   options that differ from the defaults on its own host.
/// * `datafusion.execution.spill_compression`, which encodes the worker's temporary files.
/// * The settings that cluster execution requires (see [`apply_cluster_constraints`]), which are
///   reapplied so that the options read during execution keep their cluster values. The options
///   that the driver reads when it plans the job are not affected.
///
/// Every other option follows the driver session, including options that DataFusion adds later.
pub(crate) fn create_job_context_with_storage(
    worker: &TaskContext,
    mut options: ConfigOptions,
    storage: Option<&WorkerStorageSession>,
) -> TaskContext {
    let local = worker.session_config().options();
    options.execution.target_partitions = local.execution.target_partitions;
    options.execution.planning_concurrency = local.execution.planning_concurrency;
    options.execution.spill_compression = local.execution.spill_compression;
    apply_cluster_constraints(&mut options);
    let mut config = worker.session_config().clone();
    *config.options_mut() = options;
    let runtime_env = match storage.and_then(|storage| {
        storage
            .override_env
            .as_ref()
            .map(|(runtime_env, multipart)| (&storage.stores, runtime_env, multipart))
    }) {
        Some((stores, runtime_env, multipart)) => {
            config.set_extension(Arc::clone(stores));
            config.set_extension(Arc::clone(multipart));
            Arc::clone(runtime_env)
        }
        None => worker.runtime_env(),
    };
    TaskContext::new(
        None,
        worker.session_id(),
        config,
        worker.scalar_functions().clone(),
        worker.higher_order_functions().clone(),
        worker.aggregate_functions().clone(),
        worker.window_functions().clone(),
        runtime_env,
    )
}

#[cfg(test)]
pub(crate) fn create_job_context(worker: &TaskContext, options: ConfigOptions) -> TaskContext {
    create_job_context_with_storage(worker, options, None)
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use datafusion::common::config::{
        CatalogOptions, ConfigDurationFormat, ConfigEntry, ConfigExtension,
        ConfigFilterSelectivity, ConfigMinTwoUsize, ConfigNonZeroUsize, Dialect, ExecutionOptions,
        ExplainOptions, ExtensionOptions, FormatOptions, MapKeyDedupPolicy, MaxRowGroupBytes,
        OptimizerOptions, ParquetCdcOptions, SparkOptions, SpillCompression, SqlParserOptions,
    };
    use datafusion::common::format::{
        ExplainAnalyzeCategories, ExplainFormat, MetricCategory, MetricType,
    };
    use datafusion::common::parquet_config::{
        DFParquetCompression, DFParquetEncoding, DFParquetStatistics, DFParquetWriterVersion,
        DFTimeUnit, RowGroupRangeAssignment,
    };
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use object_store::memory::InMemory;
    use sail_common_datafusion::extension::{
        SessionExtensionAccessor, TaskAttemptNumber, task_context_with_extension,
    };
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;
    use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
    use sail_common_datafusion::session::time_zone::{
        session_time_zone, set_spark_session_time_zone,
    };
    use sail_data_source::listing::staging::Publisher;

    use super::*;
    use crate::job_runner::constrain_job_context;

    #[derive(Clone, Debug)]
    struct PanickingExtension;

    impl ConfigExtension for PanickingExtension {
        const PREFIX: &'static str = "test_panicking_extension";
    }

    impl ExtensionOptions for PanickingExtension {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn cloned(&self) -> Box<dyn ExtensionOptions> {
            Box::new(self.clone())
        }

        fn set(&mut self, key: &str, _value: &str) -> Result<()> {
            internal_err!("unexpected set on {key}")
        }

        fn entries(&self) -> Vec<ConfigEntry> {
            unreachable!("JobSession::capture must not visit custom ConfigExtension::entries")
        }
    }

    fn round_trip(driver: &ConfigOptions) -> Result<(JobSession, ConfigOptions)> {
        let encoded = JobSession::capture(driver)?.encode_to_vec();
        let session =
            JobSession::decode(encoded.as_slice()).map_err(|e| internal_datafusion_err!("{e}"))?;
        let options = session.config_options()?;
        Ok((session, options))
    }

    /// The options are shipped by their printed values, so each printed value must set the
    /// option to the same value. Options that are unset by default are never shipped unset.
    #[test]
    fn printed_option_values_set_the_same_values() -> Result<()> {
        let defaults = builtin_config_entries(&ConfigOptions::default());
        for (key, value) in &defaults {
            if key.starts_with(PARQUET_PREFIX) {
                continue;
            }
            let (Some(field), Some(value)) = (key.strip_prefix(DATAFUSION_PREFIX), value) else {
                continue;
            };
            let mut options = ConfigOptions::default();
            ConfigField::set(&mut options, field, value)?;
            assert_eq!(
                builtin_config_entries(&options),
                defaults,
                "option {key} = {value}"
            );
        }
        Ok(())
    }

    /// Every built-in `ConfigOptions` sub-struct (including `FormatOptions` `None` values and
    /// all `ParquetOptions` fields) must round-trip cleanly to workers without touching custom
    /// `ConfigExtension`s. Exhaustive struct literals fail to compile if DataFusion adds a new
    /// field, ensuring its transport (including `None`) is verified here.
    #[test]
    fn job_session_round_trips_every_builtin_and_parquet_option() -> Result<()> {
        let default_exec = ExecutionOptions::default();
        let parquet = ParquetOptions {
            enable_page_index: false,
            pruning: false,
            skip_metadata: false,
            metadata_size_hint: Some(128),
            pushdown_filters: true,
            reorder_filters: true,
            force_filter_selections: true,
            schema_force_view_types: false,
            binary_as_string: true,
            coerce_int96: Some(DFTimeUnit::Millisecond),
            coerce_int96_tz: Some("America/Los_Angeles".parse()?),
            bloom_filter_on_read: false,
            max_predicate_cache_size: Some(4096),
            max_in_list_size: 7,
            enable_rle_to_dictionary: true,
            row_group_range_assignment: RowGroupRangeAssignment::Midpoint,
            data_pagesize_limit: 4096,
            write_batch_size: 64,
            writer_version: DFParquetWriterVersion::V2_0,
            skip_arrow_metadata: true,
            compression: Some(DFParquetCompression::Gzip(3)),
            dictionary_enabled: Some(false),
            dictionary_page_size_limit: 4096,
            statistics_enabled: Some(DFParquetStatistics::Chunk),
            max_row_group_size: 2048,
            max_row_group_bytes: Some(MaxRowGroupBytes::try_new(8192)?),
            created_by: "test".to_string(),
            column_index_truncate_length: Some(16),
            statistics_truncate_length: None,
            data_page_row_count_limit: 100,
            encoding: Some(DFParquetEncoding::Plain),
            bloom_filter_on_write: true,
            bloom_filter_fpp: Some(0.01),
            bloom_filter_ndv: Some(1000),
            write_row_group_number_distinct_values: true,
            allow_single_file_parallelism: false,
            maximum_parallel_row_group_writers: 3,
            maximum_buffered_record_batches_per_stream: 5,
            content_defined_chunking: ParquetCdcOptions {
                enabled: true,
                min_chunk_size: 1024,
                max_chunk_size: 8192,
                norm_level: 1,
            },
        };
        let catalog = CatalogOptions {
            create_default_catalog_and_schema: false,
            default_catalog: "custom_catalog".to_string(),
            default_schema: "custom_schema".to_string(),
            information_schema: true,
            partition_information_schema: true,
            location: Some("/tmp/catalog".to_string()),
            format: Some("parquet".to_string()),
            has_header: false,
            newlines_in_values: true,
        };
        let sql_parser = SqlParserOptions {
            parse_float_as_decimal: true,
            enable_ident_normalization: false,
            enable_options_value_normalization: true,
            dialect: Dialect::Spark,
            support_varchar_with_length: false,
            map_string_types_to_utf8view: false,
            collect_spans: true,
            recursion_limit: ConfigNonZeroUsize::try_new(25)?,
            default_null_ordering: "nulls_first".to_string(),
            enable_subquery_sort_elimination: false,
        };
        let execution = ExecutionOptions {
            batch_size: ConfigNonZeroUsize::try_new(7)?,
            perfect_hash_join_small_build_threshold: 512,
            perfect_hash_join_min_key_density: 0.25,
            coalesce_batches: false,
            collect_statistics: false,
            target_partitions: default_exec.target_partitions + 1,
            time_zone: Some("+05:30".parse()?),
            parquet,
            planning_concurrency: default_exec.planning_concurrency + 1,
            skip_physical_aggregate_schema_check: true,
            enable_migration_aggregate: false,
            spill_compression: SpillCompression::Zstd,
            sort_spill_reservation_bytes: 2048,
            sort_in_place_threshold_bytes: 1024,
            sort_pushdown_buffer_capacity: 4096,
            max_spill_file_size_bytes: ConfigNonZeroUsize::try_new(65536)?,
            enable_nlj_coordinated_fallback: false,
            meta_fetch_concurrency: ConfigNonZeroUsize::try_new(8)?,
            minimum_parallel_output_files: ConfigNonZeroUsize::try_new(2)?,
            soft_max_rows_per_output_file: ConfigNonZeroUsize::try_new(1000)?,
            soft_max_bytes_per_output_file: ConfigNonZeroUsize::try_new(65536)?,
            max_buffered_batches_per_output_file: ConfigMinTwoUsize::try_new(4)?,
            listing_table_ignore_subdirectory: false,
            listing_table_factory_infer_partitions: false,
            listing_table_hive_default_partition_name: "__NULL__".to_string(),
            enable_recursive_ctes: false,
            split_file_groups_by_statistics: true,
            keep_partition_by_columns: true,
            enable_file_stream_work_stealing: false,
            skip_partial_aggregation_probe_ratio_threshold: 0.5,
            skip_partial_aggregation_probe_rows_threshold: 500,
            use_row_number_estimates_to_optimize_partitioning: true,
            enforce_batch_size_in_joins: true,
            objectstore_writer_buffer_size: 8192,
            enable_ansi_mode: true,
            hash_join_buffering_capacity: 4096,
        };
        let optimizer = OptimizerOptions {
            enable_distinct_aggregation_soft_limit: false,
            enable_round_robin_repartition: false,
            enable_topk_aggregation: false,
            enable_window_limits: false,
            enable_window_topn: true,
            enable_topk_repartition: false,
            enable_topk_dynamic_filter_pushdown: false,
            enable_physical_uncorrelated_scalar_subquery: false,
            enable_join_dynamic_filter_pushdown: false,
            enable_aggregate_dynamic_filter_pushdown: false,
            enable_dynamic_filter_pushdown: false,
            filter_null_join_keys: true,
            repartition_aggregations: false,
            repartition_file_min_size: 4096,
            repartition_joins: false,
            allow_symmetric_joins_without_pruning: false,
            repartition_file_scans: false,
            preserve_file_partitions: 2,
            repartition_windows: false,
            repartition_sorts: false,
            subset_repartition_threshold: 8,
            prefer_existing_sort: true,
            skip_failed_rules: true,
            max_passes: 5,
            top_down_join_key_reordering: false,
            join_reordering: false,
            use_statistics_registry: true,
            prefer_hash_join: false,
            enable_piecewise_merge_join: true,
            hash_join_single_partition_threshold: 2048,
            hash_join_single_partition_threshold_rows: 256,
            hash_join_inlist_pushdown_max_size: 4096,
            hash_join_inlist_pushdown_max_distinct_values: 32,
            default_filter_selectivity: ConfigFilterSelectivity::try_new(42)?,
            prefer_existing_union: true,
            expand_views_at_output: true,
            enable_sort_pushdown: false,
            enable_leaf_expression_pushdown: false,
            enable_unions_to_filter: true,
        };
        let explain = ExplainOptions {
            logical_plan_only: true,
            physical_plan_only: true,
            show_statistics: true,
            show_sizes: false,
            show_schema: true,
            format: ExplainFormat::Tree,
            tree_maximum_render_width: 120,
            analyze_level: MetricType::Summary,
            analyze_categories: ExplainAnalyzeCategories::Only(vec![
                MetricCategory::Rows,
                MetricCategory::Bytes,
            ]),
        };
        let format_unset = FormatOptions {
            safe: false,
            null: "NULL".to_string(),
            date_format: None,
            datetime_format: None,
            timestamp_format: None,
            timestamp_tz_format: Some("%Y-%m-%d %H:%M:%S%:z".to_string()),
            time_format: None,
            duration_format: ConfigDurationFormat::Iso8601,
            types_info: true,
        };
        let format_set = FormatOptions {
            safe: false,
            null: String::new(),
            date_format: Some("%Y/%m/%d".to_string()),
            datetime_format: Some("%Y/%m/%d %H:%M:%S".to_string()),
            timestamp_format: Some("%Y/%m/%d %H:%M:%S%.f".to_string()),
            timestamp_tz_format: Some("%Y/%m/%d %H:%M:%S%:z".to_string()),
            time_format: Some("%H:%M:%S".to_string()),
            duration_format: ConfigDurationFormat::Iso8601,
            types_info: true,
        };
        let spark = SparkOptions {
            map_key_dedup_policy: MapKeyDedupPolicy::LastWin,
        };

        for format in [format_unset, format_set] {
            let mut driver = ConfigOptions::default();
            driver.catalog = catalog.clone();
            driver.sql_parser = sql_parser.clone();
            driver.execution = execution.clone();
            driver.optimizer = optimizer.clone();
            driver.explain = explain.clone();
            driver.format = format;
            driver.spark = spark.clone();
            driver.extensions.insert(PanickingExtension);
            set_spark_session_time_zone(&mut driver, "+05:30:15")?;

            let (session, options) = round_trip(&driver)?;
            assert!(
                session
                    .options
                    .keys()
                    .all(|key| !key.starts_with(PARQUET_PREFIX))
            );
            assert!(
                format!("{session:?}").contains(&format!("({} bytes)]", session.parquet.len()))
            );
            assert_eq!(options.catalog, driver.catalog);
            assert_eq!(options.sql_parser, driver.sql_parser);
            assert_eq!(options.execution, driver.execution);
            assert_eq!(options.optimizer, driver.optimizer);
            assert_eq!(options.explain, driver.explain);
            assert_eq!(options.format, driver.format);
            assert_eq!(options.spark, driver.spark);
            assert_eq!(spark_session_time_zone(&options), Some("+05:30:15"));
            assert_eq!(session_time_zone(&options), Some("+05:30:15"));
        }
        Ok(())
    }

    #[test]
    fn job_session_without_changes_has_no_options() -> Result<()> {
        let session = JobSession::capture(&ConfigOptions::default())?;
        assert!(session.options.is_empty());
        assert!(session.unset_options.is_empty());
        assert_eq!(session.spark_time_zone, None);
        assert_eq!(
            builtin_config_entries(&session.config_options()?),
            builtin_config_entries(&ConfigOptions::default())
        );
        Ok(())
    }

    /// `SparkSessionTimeZone` and `datafusion.execution.time_zone` round-trip orthogonally:
    /// Flight SQL sessions without `SparkSessionTimeZone` do not fabricate the extension on
    /// workers, and sessions with `SparkSessionTimeZone` but `execution.time_zone = None` keep
    /// `execution.time_zone = None` on workers.
    #[test]
    fn job_session_ships_time_zones_orthogonally() -> Result<()> {
        let mut flight = ConfigOptions::default();
        flight.execution.time_zone = Some("America/Los_Angeles".parse()?);
        let (flight_session, flight_options) = round_trip(&flight)?;
        assert_eq!(flight_session.spark_time_zone, None);
        assert_eq!(spark_session_time_zone(&flight_options), None);
        assert_eq!(
            flight_options.execution.time_zone,
            flight.execution.time_zone
        );
        assert_eq!(
            session_time_zone(&flight_options),
            Some("America/Los_Angeles")
        );

        let mut ext_only = ConfigOptions::default();
        insert_spark_session_time_zone(&mut ext_only, "+05:30:15")?;
        assert_eq!(ext_only.execution.time_zone, None);
        let (_, ext_only_options) = round_trip(&ext_only)?;
        assert_eq!(
            spark_session_time_zone(&ext_only_options),
            Some("+05:30:15")
        );
        assert_eq!(ext_only_options.execution.time_zone, None);

        for time_zone in [
            "America/Los_Angeles",
            "PST",
            "Z",
            "GMT+8",
            "+05:30",
            "+05:30:15",
        ] {
            let mut driver = ConfigOptions::default();
            set_spark_session_time_zone(&mut driver, time_zone)?;
            let (_, options) = round_trip(&driver)?;
            assert_eq!(spark_session_time_zone(&options), Some(time_zone));
            assert_eq!(session_time_zone(&options), session_time_zone(&driver));
            assert_eq!(options.execution.time_zone, driver.execution.time_zone);
        }
        Ok(())
    }

    #[test]
    fn job_session_rejects_unknown_or_corrupt_options() {
        for session in [
            JobSession {
                options: HashMap::from([(
                    "datafusion.execution.unknown".to_string(),
                    "1".to_string(),
                )]),
                ..Default::default()
            },
            JobSession {
                options: HashMap::from([(
                    "spark.sql.ansi.enabled".to_string(),
                    "true".to_string(),
                )]),
                ..Default::default()
            },
            JobSession {
                unset_options: vec!["datafusion.execution.batch_size".to_string()],
                ..Default::default()
            },
            JobSession {
                parquet: vec![0xff],
                ..Default::default()
            },
        ] {
            assert!(session.config_options().is_err());
        }
    }

    #[test]
    fn job_context_follows_the_driver_except_worker_local_settings() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let multipart = {
            let store = Arc::clone(&store);
            Arc::new(MultipartStoreProvider::new(move |_| {
                Ok(Some(Arc::clone(&store) as _))
            }))
        };
        let mut config = SessionConfig::new()
            .with_extension(Arc::new(ShuffleWriteConfig::new(1024)))
            .with_extension(multipart);
        config.options_mut().execution.spill_compression = SpillCompression::Lz4Frame;
        let session = SessionContext::new_with_config(config);
        let memory_url = ObjectStoreUrl::parse("memory://")?;
        session.register_object_store(memory_url.as_ref(), store);
        let worker = session.task_ctx();

        let mut driver = ConfigOptions::default();
        driver.execution.batch_size = ConfigNonZeroUsize::try_new(7)?;
        driver.execution.target_partitions = worker.session_config().target_partitions() + 1;
        driver.execution.planning_concurrency = 1;
        driver.execution.spill_compression = SpillCompression::Zstd;
        driver.execution.enable_nlj_coordinated_fallback = true;
        driver.optimizer.enable_join_dynamic_filter_pushdown = true;
        driver.execution.parquet.metadata_size_hint = Some(128);
        set_spark_session_time_zone(&mut driver, "America/Los_Angeles")?;

        let job = create_job_context(&worker, driver);
        let options = job.session_config().options();
        let local = worker.session_config().options();
        assert_eq!(options.execution.batch_size.get(), 7);
        assert_eq!(options.execution.parquet.metadata_size_hint, Some(128));
        assert_eq!(session_time_zone(options), Some("America/Los_Angeles"));
        assert_eq!(
            options.execution.target_partitions,
            local.execution.target_partitions
        );
        assert_eq!(
            options.execution.planning_concurrency,
            local.execution.planning_concurrency
        );
        assert_eq!(
            options.execution.spill_compression,
            SpillCompression::Lz4Frame
        );
        assert!(!options.execution.enable_nlj_coordinated_fallback);
        assert!(!options.optimizer.enable_join_dynamic_filter_pushdown);
        assert_eq!(job.session_id(), worker.session_id());
        assert!(Arc::ptr_eq(&job.runtime_env(), &worker.runtime_env()));
        assert_eq!(job.extension::<ShuffleWriteConfig>()?.buffer_size(), 1024);
        assert!(matches!(
            Publisher::try_new(&job, &memory_url)?,
            Publisher::Multipart { .. }
        ));
        let attempt_ctx = task_context_with_extension(&job, Arc::new(TaskAttemptNumber(1)));
        assert!(matches!(
            Publisher::try_new(&attempt_ctx, &memory_url)?,
            Publisher::Multipart { .. }
        ));
        assert_eq!(TaskAttemptNumber::of(&attempt_ctx), Some(1));
        assert_eq!(
            job.scalar_functions().len(),
            worker.scalar_functions().len()
        );
        Ok(())
    }

    #[test]
    fn constrain_job_context_is_zero_alloc_when_already_constrained() -> Result<()> {
        let mut config =
            SessionConfig::new().with_extension(Arc::new(ShuffleWriteConfig::new(2048)));
        apply_cluster_constraints(config.options_mut());
        let already = SessionContext::new_with_config(config).task_ctx();
        let constrained = constrain_job_context(Arc::clone(&already));
        assert!(Arc::ptr_eq(&already, &constrained));

        let mut config =
            SessionConfig::new().with_extension(Arc::new(ShuffleWriteConfig::new(2048)));
        config.options_mut().set(
            "datafusion.optimizer.enable_dynamic_filter_pushdown",
            "true",
        )?;
        let unconstrained = SessionContext::new_with_config(config).task_ctx();
        assert!(
            unconstrained
                .session_config()
                .options()
                .optimizer
                .enable_join_dynamic_filter_pushdown
        );

        let constrained = constrain_job_context(Arc::clone(&unconstrained));
        assert!(!Arc::ptr_eq(&unconstrained, &constrained));
        let options = constrained.session_config().options();
        assert!(!options.execution.enable_nlj_coordinated_fallback);
        assert!(!options.optimizer.enable_join_dynamic_filter_pushdown);
        assert!(options.optimizer.enable_topk_dynamic_filter_pushdown);
        assert!(options.optimizer.enable_aggregate_dynamic_filter_pushdown);
        assert_eq!(constrained.session_id(), unconstrained.session_id());
        assert!(Arc::ptr_eq(
            &constrained.runtime_env(),
            &unconstrained.runtime_env()
        ));
        assert_eq!(
            constrained.extension::<ShuffleWriteConfig>()?.buffer_size(),
            2048
        );
        Ok(())
    }

    #[tokio::test]
    async fn create_job_context_preserves_worker_runtime_handle() -> Result<()> {
        let runtime = sail_common::runtime::RuntimeHandle::current();
        let expected_id = runtime.primary().id();
        let worker_config = SessionConfig::new().with_extension(Arc::new(runtime));
        let worker = SessionContext::new_with_config(worker_config).task_ctx();
        let (_, driver_options) = round_trip(&ConfigOptions::default())?;

        let job = create_job_context(&worker, driver_options);
        let preserved = job.extension::<sail_common::runtime::RuntimeHandle>()?;
        assert_eq!(preserved.primary().id(), expected_id);
        Ok(())
    }
}
