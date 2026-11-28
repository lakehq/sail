// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use datafusion::common::{Result, internal_datafusion_err};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use sail_common::actor::ActorSystem;
use sail_common::config::AppConfig;
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::display::DefaultCatalogDisplay;
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::session::time_zone::set_spark_session_time_zone;
use sail_plan::catalog::SparkCatalogObjectDisplay;
use sail_plan::formatter::SparkPlanFormatter;
use sail_session::session_factory::{
    ServerSessionFactory, ServerSessionInfo, ServerSessionMutator, SessionFactory,
};
use sail_session::session_manager::{
    ServerSessionFactoryFn, SessionManager, create_session_manager,
};

use crate::error::SparkResult;
use crate::session::{SparkSession, SparkSessionOptions};

/// The session mutator that makes a server session a Spark session.
///
/// An embedder that needs to extend server sessions (for example, to register
/// a data source or a table function) can wrap this mutator in its own
/// [`ServerSessionMutator`] and pass the resulting session factory to
/// [`create_spark_session_manager_with_factory`].
pub struct SparkSessionMutator {
    config: Arc<AppConfig>,
}

impl SparkSessionMutator {
    pub fn new(config: Arc<AppConfig>) -> Self {
        Self { config }
    }
}

impl ServerSessionMutator for SparkSessionMutator {
    fn mutate_config(
        &self,
        config: SessionConfig,
        info: &ServerSessionInfo,
    ) -> Result<SessionConfig> {
        let plan_service = PlanService::new(
            Box::new(DefaultCatalogDisplay::<SparkCatalogObjectDisplay>::default()),
            Box::new(SparkPlanFormatter),
        );
        let spark = Arc::new(
            SparkSession::try_new(
                info.session_id.clone(),
                info.client_session_id.clone(),
                info.user_id.clone(),
                SparkSessionOptions {
                    execution_heartbeat_interval: Duration::from_secs(
                        self.config.spark.execution_heartbeat_interval_secs,
                    ),
                    parquet_binary_as_string: self.config.parquet.binary_as_string,
                },
            )
            .map_err(|e| internal_datafusion_err!("{e}"))?,
        );
        let config_service = SessionConfigService::new(spark.clone());
        let plan_config = spark
            .plan_config()
            .map_err(|e| internal_datafusion_err!("{e}"))?;
        let mut config = config;
        set_spark_session_time_zone(config.options_mut(), &plan_config.session_timezone)?;
        Ok(config
            .with_extension(Arc::new(plan_service))
            .with_extension(spark)
            .with_extension(Arc::new(config_service)))
    }

    fn mutate_state(
        &self,
        builder: SessionStateBuilder,
        _info: &ServerSessionInfo,
    ) -> Result<SessionStateBuilder> {
        Ok(builder)
    }

    fn mutate_runtime_env(
        &self,
        builder: RuntimeEnvBuilder,
        _info: &ServerSessionInfo,
    ) -> Result<RuntimeEnvBuilder> {
        Ok(builder)
    }
}

/// Records the DataFusion options a Spark session starts with, which a RESET of a native option
/// restores, once the session factory has built the session, so that they include the changes
/// of every mutator that wraps [`SparkSessionMutator`].
pub(crate) fn record_initial_native_config(context: &SessionContext) {
    let state = context.state_ref();
    let state = state.read();
    if let Some(spark) = state.config().get_extension::<SparkSession>() {
        spark.set_initial_native_config(state.config_options().clone());
    }
}

/// A session factory that records the DataFusion options each session starts with before the
/// session manager hands the session to any request.
struct SparkSessionFactory {
    inner: Box<dyn SessionFactory<ServerSessionInfo>>,
}

impl SessionFactory<ServerSessionInfo> for SparkSessionFactory {
    fn create(&mut self, info: ServerSessionInfo) -> Result<SessionContext> {
        let context = self.inner.create(info)?;
        record_initial_native_config(&context);
        Ok(context)
    }
}

/// The session factory used by the Spark Connect server by default.
pub fn create_spark_session_factory(
    config: Arc<AppConfig>,
    runtime: RuntimeHandle,
) -> Box<dyn SessionFactory<ServerSessionInfo>> {
    let mutator = Box::new(SparkSessionMutator::new(config.clone()));
    Box::new(ServerSessionFactory::new(config, runtime, mutator))
}

pub async fn create_spark_session_manager(
    config: Arc<AppConfig>,
    runtime: RuntimeHandle,
    system: &mut ActorSystem,
) -> SparkResult<SessionManager> {
    create_spark_session_manager_with_factory(config, runtime, system, create_spark_session_factory)
        .await
}

/// Creates the session manager with a session factory chosen by the caller.
/// The factory is expected to build on [`SparkSessionMutator`].
pub async fn create_spark_session_manager_with_factory(
    config: Arc<AppConfig>,
    runtime: RuntimeHandle,
    system: &mut ActorSystem,
    session_factory_fn: ServerSessionFactoryFn,
) -> SparkResult<SessionManager> {
    Ok(create_session_manager(
        config.clone(),
        runtime,
        move |config, runtime| -> Box<dyn SessionFactory<ServerSessionInfo>> {
            Box::new(SparkSessionFactory {
                inner: session_factory_fn(config, runtime),
            })
        },
        Duration::from_secs(config.spark.session_timeout_secs),
        system,
    )
    .await?)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::{Arc, OnceLock};

    use sail_common::config::AppConfig;
    use sail_common::runtime::{RuntimeHandle, RuntimeManager};
    use sail_telemetry::telemetry::init_telemetry;
    use sail_telemetry::{ResourceKind, ResourceOptions};

    /// Returns the configuration and the runtime for a test that creates sessions with a session
    /// manager. The session manager needs telemetry, which a process can only initialize once, so
    /// every such test in the process shares them.
    pub(crate) fn test_runtime() -> Result<(Arc<AppConfig>, RuntimeHandle), String> {
        static RUNTIME: OnceLock<Result<(Arc<AppConfig>, RuntimeManager), String>> =
            OnceLock::new();
        let (config, runtime) = RUNTIME
            .get_or_init(|| {
                let config = Arc::new(AppConfig::load().map_err(|e| e.to_string())?);
                let runtime =
                    RuntimeManager::try_new(&config.runtime).map_err(|e| e.to_string())?;
                runtime
                    .handle()
                    .primary()
                    .block_on(async {
                        init_telemetry(
                            &config.telemetry,
                            &config.catalog.system,
                            ResourceOptions {
                                kind: ResourceKind::Server,
                            },
                        )
                    })
                    .map_err(|e| e.to_string())?;
                Ok((config, runtime))
            })
            .as_ref()
            .map_err(Clone::clone)?;
        Ok((config.clone(), runtime.handle()))
    }
}
