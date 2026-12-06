// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashSet;
use std::env;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::common::runtime::set_join_set_tracer;
use fastrace::collector::{Config, Reporter, SpanRecord};
use fastrace_opentelemetry::OpenTelemetryReporter;
use log::{Log, debug};
use opentelemetry::InstrumentationScope;
use opentelemetry::logs::LoggerProvider;
use opentelemetry::metrics::{Meter, MeterProvider};
use opentelemetry_appender_log::OpenTelemetryLogBridge;
use opentelemetry_otlp::tonic_types::transport::ClientTlsConfig;
use opentelemetry_otlp::{LogExporter, Protocol, WithExportConfig, WithTonicConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::{BatchConfigBuilder, BatchLogProcessor, SdkLoggerProvider};
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
use sail_common::actor::ActorSystem;
use sail_common::config::{
    OtlpProtocol, SystemCatalogConfig, SystemCatalogStore, SystemTelemetrySignal, TelemetryConfig,
    TelemetryOtlpExporterConfig, TelemetrySignal,
};
use sail_system_store::{SystemStoreHandle, SystemStoreReader};
use url::Url;

use crate::error::{TelemetryError, TelemetryResult};
use crate::events::{SystemEventLogProcessor, SystemEventReporter};
use crate::execution::join_set::DefaultJoinSetTracer;
use crate::loggers::composite::CompositeLogger;
use crate::loggers::span::SpanEventLogger;
use crate::metrics::{
    MetricManager, MetricRegistry, SystemMetricExporter, SystemMetricExporterTarget,
    SystemMetricReporter,
};
use crate::{ResourceKind, ResourceOptions, SCOPE_NAME};

enum TelemetryStatus {
    Uninitialized,
    Initialized(Box<TelemetryState>),
    Failed,
    Finalized,
}

#[derive(Default)]
struct TelemetryState {
    meter_provider: Option<SdkMeterProvider>,
    meter: Option<Meter>,
    metrics: Option<MetricManager>,
    logger_provider: Option<SdkLoggerProvider>,
    runtime: Option<tokio::runtime::Handle>,
    actor_system: Option<ActorSystem>,
    system_store: Option<SystemStoreHandle>,
}

static TELEMETRY_STATUS: Mutex<TelemetryStatus> = Mutex::new(TelemetryStatus::Uninitialized);

pub fn init_telemetry(
    config: &TelemetryConfig,
    system_config: &SystemCatalogConfig,
    resource: ResourceOptions,
) -> TelemetryResult<()> {
    validate_telemetry_config(config)?;

    let mut status = TELEMETRY_STATUS
        .lock()
        .map_err(|e| TelemetryError::internal(e.to_string()))?;

    match *status {
        TelemetryStatus::Uninitialized => {
            let mut state = TelemetryState::default();
            match init_traces(config, &mut state, &resource)
                .and_then(|()| init_system_store(system_config, &mut state, &resource))
                .and_then(|()| init_logs(config, &mut state, &resource))
                .and_then(|()| init_metrics(config, &mut state, &resource))
                .and_then(|()| init_datafusion_telemetry())
            {
                Ok(()) => {
                    debug!("OpenTelemetry initialized");
                    *status = TelemetryStatus::Initialized(Box::new(state));
                    Ok(())
                }
                Err(e) => {
                    *status = TelemetryStatus::Failed;
                    Err(e)
                }
            }
        }
        TelemetryStatus::Initialized(_) => {
            Err(TelemetryError::internal("telemetry already initialized"))
        }
        TelemetryStatus::Failed => Err(TelemetryError::internal(
            "telemetry failed to initialize previously",
        )),
        TelemetryStatus::Finalized => Err(TelemetryError::internal(
            "telemetry has been finalized and cannot be re-initialized",
        )),
    }
}

fn validate_telemetry_config(config: &TelemetryConfig) -> TelemetryResult<()> {
    let mut seen = HashSet::new();
    for signal in &config.exporter.otlp.signals {
        if !seen.insert(*signal) {
            return Err(TelemetryError::invalid(
                "duplicate signal in telemetry.exporter.otlp.signals",
            ));
        }
    }
    if let Some(endpoint) = config.exporter.otlp.endpoint.as_deref() {
        parse_otlp_endpoint(endpoint)?;
    } else if !config.exporter.otlp.signals.is_empty() {
        return Err(TelemetryError::invalid(
            "telemetry.exporter.otlp.endpoint must be set when telemetry.exporter.otlp.signals is non-empty",
        ));
    }

    let mut seen = HashSet::new();
    for signal in &config.exporter.system.signals {
        if !seen.insert(*signal) {
            return Err(TelemetryError::invalid(
                "duplicate signal in telemetry.exporter.system.signals",
            ));
        }
    }

    if config.logs_export_batch_size > config.logs_export_max_queue_size {
        return Err(TelemetryError::invalid(
            "telemetry.logs_export_batch_size must not exceed telemetry.logs_export_max_queue_size",
        ));
    }

    Ok(())
}

fn init_system_store(
    config: &SystemCatalogConfig,
    state: &mut TelemetryState,
    resource: &ResourceOptions,
) -> TelemetryResult<()> {
    state.runtime = Some(tokio::runtime::Handle::try_current().map_err(|error| {
        TelemetryError::internal(format!("failed to get runtime handle: {error}"))
    })?);
    // The system catalog is owned by server processes. Workers report telemetry to the driver
    // and must not open the configured store path themselves.
    if resource.kind == ResourceKind::Worker {
        return Ok(());
    }
    let mut actor_system = ActorSystem::new();
    let handle = match &config.store {
        SystemCatalogStore::Memory => Ok(SystemStoreHandle::memory(&mut actor_system)),
        SystemCatalogStore::Disk { path } => SystemStoreHandle::fjall(&mut actor_system, path),
    }
    .map_err(|error| {
        TelemetryError::internal(format!("failed to initialize system store: {error}"))
    })?;
    state.system_store = Some(handle);
    state.actor_system = Some(actor_system);
    Ok(())
}

fn init_traces(
    config: &TelemetryConfig,
    _: &mut TelemetryState,
    resource: &ResourceOptions,
) -> TelemetryResult<()> {
    if config.exporter.otlp.exports_signal(TelemetrySignal::Traces) {
        let endpoint = config.exporter.otlp.endpoint.as_deref().ok_or_else(|| {
            TelemetryError::invalid(
                "telemetry.exporter.otlp.endpoint must be set when exporting traces via OTLP",
            )
        })?;
        let exporter = build_otlp_span_exporter(endpoint, &config.exporter.otlp)?;
        let reporter = OpenTelemetryReporter::new(
            exporter,
            Cow::Owned(get_resource(resource)),
            get_instrumentation_scope(),
        );
        let reporter_config = Config::default().report_interval(Duration::from_secs(
            config.traces_export_interval_secs.get(),
        ));
        fastrace::set_reporter(reporter, reporter_config)
    } else {
        let reporter_config = Config::default().report_interval(Duration::MAX);
        // We use `NoOpReporter` instead of `ConsoleReporter` to avoid duplicated span output
        // to the console.
        fastrace::set_reporter(NoOpReporter, reporter_config)
    }
    Ok(())
}

fn init_metrics(
    config: &TelemetryConfig,
    state: &mut TelemetryState,
    resource: &ResourceOptions,
) -> TelemetryResult<()> {
    let export_system = config
        .exporter
        .system
        .exports_signal(SystemTelemetrySignal::Metrics);
    let export_otlp = config
        .exporter
        .otlp
        .exports_signal(TelemetrySignal::Metrics);
    if export_system || export_otlp {
        let mut provider = SdkMeterProvider::builder().with_resource(get_resource(resource));
        if export_system {
            let target = if resource.kind == ResourceKind::Worker {
                SystemMetricExporterTarget::Remote
            } else {
                SystemMetricExporterTarget::Local(SystemMetricReporter::new(
                    state.system_store.clone().ok_or_else(|| {
                        TelemetryError::internal("system store telemetry is not initialized")
                    })?,
                ))
            };
            let system_reader = PeriodicReader::builder(SystemMetricExporter::new(target))
                .with_interval(Duration::from_secs(
                    config.metrics_export_interval_secs.get(),
                ))
                .build();
            provider = provider.with_reader(system_reader);
        }
        if export_otlp {
            let endpoint = config.exporter.otlp.endpoint.as_deref().ok_or_else(|| {
                TelemetryError::invalid(
                    "telemetry.exporter.otlp.endpoint must be set when exporting metrics via OTLP",
                )
            })?;
            let exporter = build_otlp_metric_exporter(endpoint, &config.exporter.otlp)?;
            let reader = PeriodicReader::builder(exporter)
                .with_interval(Duration::from_secs(
                    config.metrics_export_interval_secs.get(),
                ))
                .build();
            provider = provider.with_reader(reader);
        }
        let provider = provider.build();
        let meter = provider.meter_with_scope(get_instrumentation_scope());
        state.meter_provider = Some(provider);
        state.metrics = Some(MetricManager {
            registry: Arc::new(MetricRegistry::new(&meter)),
            collection_interval: Duration::from_secs(config.metrics_collection_interval_secs.get()),
        });
        state.meter = Some(meter);
    }
    Ok(())
}

fn init_logs(
    config: &TelemetryConfig,
    state: &mut TelemetryState,
    resource: &ResourceOptions,
) -> TelemetryResult<()> {
    let primary =
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
            .format(move |buf, record| {
                let level = record.level();
                let target = record.target();
                let style = buf.default_level_style(level);
                let timestamp = buf.timestamp();
                let args = record.args();
                writeln!(buf, "[{timestamp} {style}{level}{style:#} {target}] {args}")
            })
            .build();
    let primary = Box::new(primary);
    let max_level = primary.filter();

    let mut secondary: Vec<Box<dyn Log>> = vec![];
    let system_store = state.system_store.clone();
    let mut provider = SdkLoggerProvider::builder().with_resource(get_resource(resource));
    if let Some(store) = system_store {
        provider = provider.with_log_processor(SystemEventLogProcessor::new(store));
    }

    let export_otlp_logs = config.exporter.otlp.exports_signal(TelemetrySignal::Logs);
    if export_otlp_logs {
        let endpoint = config.exporter.otlp.endpoint.as_deref().ok_or_else(|| {
            TelemetryError::invalid(
                "telemetry.exporter.otlp.endpoint must be set when exporting logs via OTLP",
            )
        })?;
        let exporter = build_otlp_log_exporter(endpoint, &config.exporter.otlp)?;
        let batch_config = BatchConfigBuilder::default()
            .with_scheduled_delay(Duration::from_secs(config.logs_export_interval_secs.get()))
            .with_max_queue_size(config.logs_export_max_queue_size.get())
            .with_max_export_batch_size(config.logs_export_batch_size.get())
            .build();
        let processor = BatchLogProcessor::builder(exporter)
            .with_batch_config(batch_config)
            .build();
        provider = provider.with_log_processor(processor);
    }
    let provider = provider.build();
    if export_otlp_logs {
        secondary.push(Box::new(OpenTelemetryLogBridge::new(&provider)));
    }
    state.logger_provider = Some(provider);
    if config.export_traces() {
        secondary.push(Box::new(SpanEventLogger));
    }

    log::set_boxed_logger(Box::new(CompositeLogger::new(primary, secondary)))
        .map_err(|e| TelemetryError::internal(e.to_string()))?;
    log::set_max_level(max_level);
    Ok(())
}

fn init_datafusion_telemetry() -> TelemetryResult<()> {
    set_join_set_tracer(&DefaultJoinSetTracer)
        .map_err(|e| TelemetryError::internal(e.to_string()))?;
    Ok(())
}

pub fn shutdown_telemetry() {
    debug!("Shutting down OpenTelemetry...");
    fastrace::flush();
    let state = TELEMETRY_STATUS.lock().ok().and_then(|mut status| {
        let previous = std::mem::replace(&mut *status, TelemetryStatus::Finalized);
        match previous {
            TelemetryStatus::Initialized(state) => Some(state),
            previous => {
                *status = previous;
                None
            }
        }
    });
    if let Some(state) = state {
        if let Some(provider) = state.meter_provider {
            let _ = provider.shutdown();
        }
        if let Some(provider) = state.logger_provider {
            let _ = provider.shutdown();
        }
        if let (Some(runtime), Some(store)) = (state.runtime.clone(), state.system_store) {
            runtime.block_on(async {
                let _ = store.flush().await;
                let _ = store.shutdown().await;
            });
        }
        if let (Some(runtime), Some(mut actor_system)) = (state.runtime, state.actor_system) {
            runtime.block_on(actor_system.join());
        }
    }
}

pub fn global_metrics() -> Option<MetricManager> {
    TELEMETRY_STATUS
        .lock()
        .ok()
        .and_then(|status| match &*status {
            TelemetryStatus::Initialized(state) => state.metrics.clone(),
            _ => None,
        })
}

pub fn global_system_store_reader() -> Option<SystemStoreReader> {
    TELEMETRY_STATUS
        .lock()
        .ok()
        .and_then(|status| match &*status {
            TelemetryStatus::Initialized(state) => {
                state.system_store.as_ref().map(SystemStoreHandle::reader)
            }
            _ => None,
        })
}

pub fn global_system_event_reporter() -> Option<SystemEventReporter> {
    TELEMETRY_STATUS
        .lock()
        .ok()
        .and_then(|status| match &*status {
            TelemetryStatus::Initialized(state) => state.logger_provider.as_ref().map(|provider| {
                SystemEventReporter::new(provider.logger_with_scope(get_instrumentation_scope()))
            }),
            _ => None,
        })
}

pub fn global_system_metric_reporter() -> Option<SystemMetricReporter> {
    TELEMETRY_STATUS
        .lock()
        .ok()
        .and_then(|status| match &*status {
            TelemetryStatus::Initialized(state) => {
                state.system_store.clone().map(SystemMetricReporter::new)
            }
            _ => None,
        })
}

/// A fastrace reporter that does nothing.
pub struct NoOpReporter;

impl Reporter for NoOpReporter {
    fn report(&mut self, _spans: Vec<SpanRecord>) {}
}

fn build_otlp_span_exporter(
    endpoint: &str,
    config: &TelemetryOtlpExporterConfig,
) -> TelemetryResult<opentelemetry_otlp::SpanExporter> {
    let exporter = match config.protocol {
        OtlpProtocol::Grpc => configure_tonic_exporter(
            opentelemetry_otlp::SpanExporter::builder().with_tonic(),
            endpoint,
            config,
        )?
        .build()?,
        OtlpProtocol::HttpBinary | OtlpProtocol::HttpJson => {
            let endpoint = build_http_signal_endpoint(endpoint, "/v1/traces")?;
            configure_http_exporter(
                opentelemetry_otlp::SpanExporter::builder().with_http(),
                &endpoint,
                config,
            )
            .build()?
        }
    };
    Ok(exporter)
}

fn build_otlp_metric_exporter(
    endpoint: &str,
    config: &TelemetryOtlpExporterConfig,
) -> TelemetryResult<opentelemetry_otlp::MetricExporter> {
    // Emit only active metrics. Since metrics may have attributes for sessions or jobs,
    // we do not want to emit metrics after the session or job has ended.
    let exporter = match config.protocol {
        OtlpProtocol::Grpc => configure_tonic_exporter(
            opentelemetry_otlp::MetricExporter::builder().with_tonic(),
            endpoint,
            config,
        )?
        .with_temporality(Temporality::Delta)
        .build()?,
        OtlpProtocol::HttpBinary | OtlpProtocol::HttpJson => {
            let endpoint = build_http_signal_endpoint(endpoint, "/v1/metrics")?;
            configure_http_exporter(
                opentelemetry_otlp::MetricExporter::builder().with_http(),
                &endpoint,
                config,
            )
            .with_temporality(Temporality::Delta)
            .build()?
        }
    };
    Ok(exporter)
}

fn build_otlp_log_exporter(
    endpoint: &str,
    config: &TelemetryOtlpExporterConfig,
) -> TelemetryResult<LogExporter> {
    let exporter = match config.protocol {
        OtlpProtocol::Grpc => {
            configure_tonic_exporter(LogExporter::builder().with_tonic(), endpoint, config)?
                .build()?
        }
        OtlpProtocol::HttpBinary | OtlpProtocol::HttpJson => {
            let endpoint = build_http_signal_endpoint(endpoint, "/v1/logs")?;
            configure_http_exporter(LogExporter::builder().with_http(), &endpoint, config)
                .build()?
        }
    };
    Ok(exporter)
}

fn parse_otlp_endpoint(endpoint: &str) -> TelemetryResult<Url> {
    let url = Url::parse(endpoint)
        .map_err(|e| TelemetryError::invalid(format!("invalid OTLP endpoint '{endpoint}': {e}")))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(TelemetryError::invalid(format!(
            "invalid OTLP endpoint '{endpoint}': expected an http or https URL with a host"
        )));
    }
    Ok(url)
}

fn build_http_signal_endpoint(endpoint: &str, signal_path: &str) -> TelemetryResult<String> {
    let mut url = parse_otlp_endpoint(endpoint)?;
    let base_path = url.path().trim_end_matches('/');
    let signal_path = signal_path.trim_start_matches('/');
    let path = if base_path.is_empty() {
        format!("/{signal_path}")
    } else {
        format!("{base_path}/{signal_path}")
    };
    url.set_path(&path);
    Ok(url.into())
}

fn configure_tonic_exporter<B>(
    builder: B,
    endpoint: &str,
    config: &TelemetryOtlpExporterConfig,
) -> TelemetryResult<B>
where
    B: WithExportConfig + WithTonicConfig,
{
    let url = parse_otlp_endpoint(endpoint)?;
    let is_https = url.scheme() == "https";
    let builder = builder
        .with_endpoint(url)
        .with_protocol(get_otlp_protocol(&config.protocol))
        .with_timeout(Duration::from_secs(config.timeout_secs.get()));
    let builder = if is_https {
        builder.with_tls_config(ClientTlsConfig::new().with_enabled_roots())
    } else {
        builder
    };
    Ok(builder)
}

fn configure_http_exporter<B>(builder: B, endpoint: &str, config: &TelemetryOtlpExporterConfig) -> B
where
    B: WithExportConfig,
{
    builder
        .with_endpoint(endpoint.to_string())
        .with_protocol(get_otlp_protocol(&config.protocol))
        .with_timeout(Duration::from_secs(config.timeout_secs.get()))
}

fn get_otlp_protocol(protocol: &OtlpProtocol) -> Protocol {
    match protocol {
        OtlpProtocol::Grpc => Protocol::Grpc,
        OtlpProtocol::HttpBinary => Protocol::HttpBinary,
        OtlpProtocol::HttpJson => Protocol::HttpJson,
    }
}

fn get_resource(resource: &ResourceOptions) -> Resource {
    Resource::builder()
        .with_service_name(resource.kind.service_name())
        .build()
}

fn get_instrumentation_scope() -> InstrumentationScope {
    InstrumentationScope::builder(SCOPE_NAME)
        .with_version(env!("CARGO_PKG_VERSION"))
        .build()
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};

    use sail_common::config::{TelemetryExporterConfig, TelemetrySystemExporterConfig};

    use super::*;

    fn default_telemetry_config() -> TelemetryResult<TelemetryConfig> {
        let interval = NonZeroU64::new(5).ok_or_else(|| TelemetryError::invalid("interval"))?;
        let timeout = NonZeroU64::new(10).ok_or_else(|| TelemetryError::invalid("timeout"))?;
        let queue_size =
            NonZeroUsize::new(65536).ok_or_else(|| TelemetryError::invalid("queue size"))?;
        let batch_size =
            NonZeroUsize::new(512).ok_or_else(|| TelemetryError::invalid("batch size"))?;
        Ok(TelemetryConfig {
            exporter: TelemetryExporterConfig {
                otlp: TelemetryOtlpExporterConfig {
                    signals: vec![],
                    endpoint: None,
                    protocol: OtlpProtocol::Grpc,
                    timeout_secs: timeout,
                },
                system: TelemetrySystemExporterConfig { signals: vec![] },
            },
            traces_export_interval_secs: interval,
            metrics_export_interval_secs: interval,
            metrics_collection_interval_secs: interval,
            logs_export_interval_secs: interval,
            logs_export_max_queue_size: queue_size,
            logs_export_batch_size: batch_size,
        })
    }

    #[test]
    fn test_validate_telemetry_config() -> TelemetryResult<()> {
        let mut config = default_telemetry_config()?;
        assert!(validate_telemetry_config(&config).is_ok());

        config.exporter.otlp.endpoint = Some("   ".to_string());
        assert!(validate_telemetry_config(&config).is_err());

        config.exporter.otlp.endpoint = None;
        config.exporter.otlp.signals = vec![TelemetrySignal::Traces];
        assert!(validate_telemetry_config(&config).is_err());

        config.exporter.otlp.endpoint = Some("".to_string());
        assert!(validate_telemetry_config(&config).is_err());

        config.exporter.otlp.endpoint = Some("   ".to_string());
        assert!(validate_telemetry_config(&config).is_err());

        config.exporter.otlp.endpoint = Some("http://local host:4317".to_string());
        assert!(validate_telemetry_config(&config).is_err());

        config.exporter.otlp.endpoint = Some("http://localhost:4317".to_string());
        config.exporter.system.signals = vec![SystemTelemetrySignal::Metrics];
        assert!(validate_telemetry_config(&config).is_ok());

        config.exporter.otlp.signals = vec![TelemetrySignal::Traces, TelemetrySignal::Traces];
        assert!(validate_telemetry_config(&config).is_err());

        config.exporter.otlp.signals = vec![TelemetrySignal::Traces];
        config.exporter.system.signals = vec![
            SystemTelemetrySignal::Metrics,
            SystemTelemetrySignal::Metrics,
        ];
        assert!(validate_telemetry_config(&config).is_err());

        config.exporter.system.signals = vec![SystemTelemetrySignal::Metrics];
        config.logs_export_max_queue_size =
            NonZeroUsize::new(10).ok_or_else(|| TelemetryError::invalid("queue size"))?;
        config.logs_export_batch_size =
            NonZeroUsize::new(11).ok_or_else(|| TelemetryError::invalid("batch size"))?;
        assert!(validate_telemetry_config(&config).is_err());

        config.logs_export_batch_size =
            NonZeroUsize::new(10).ok_or_else(|| TelemetryError::invalid("batch size"))?;
        assert!(validate_telemetry_config(&config).is_ok());

        Ok(())
    }

    #[test]
    fn test_parse_otlp_endpoint() -> TelemetryResult<()> {
        assert_eq!(
            parse_otlp_endpoint("http://localhost:4317")?.scheme(),
            "http"
        );
        assert_eq!(
            parse_otlp_endpoint("https://otel-collector.example.com:4317")?.scheme(),
            "https"
        );
        assert_eq!(
            parse_otlp_endpoint("HTTPS://otel-collector.example.com:4317")?.scheme(),
            "https"
        );
        for invalid in [
            "",
            "   ",
            "\t\n",
            "http://local host:4317",
            "/v1/traces",
            "localhost:4317",
            "ftp://localhost:4317",
            "http://",
        ] {
            assert!(
                parse_otlp_endpoint(invalid).is_err(),
                "expected invalid endpoint to fail: {invalid:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_build_http_signal_endpoint() -> TelemetryResult<()> {
        assert_eq!(
            build_http_signal_endpoint("http://localhost:4318", "/v1/traces")?,
            "http://localhost:4318/v1/traces"
        );
        assert_eq!(
            build_http_signal_endpoint("https://collector.example.com/otlp/", "/v1/metrics")?,
            "https://collector.example.com/otlp/v1/metrics"
        );
        assert_eq!(
            build_http_signal_endpoint("https://collector.example.com/otlp?token=abc", "/v1/logs")?,
            "https://collector.example.com/otlp/v1/logs?token=abc"
        );
        assert_eq!(
            build_http_signal_endpoint(
                "https://collector.example.com/otlp/?token=abc",
                "/v1/metrics"
            )?,
            "https://collector.example.com/otlp/v1/metrics?token=abc"
        );
        for invalid in [
            "",
            "   ",
            "http://local host:4318",
            "/v1/traces",
            "localhost:4318",
            "ftp://localhost:4318",
            "http://",
        ] {
            assert!(
                build_http_signal_endpoint(invalid, "/v1/traces").is_err(),
                "expected invalid endpoint to fail: {invalid:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_build_otlp_exporters_all_protocols() -> TelemetryResult<()> {
        let timeout_secs = NonZeroU64::new(10).ok_or_else(|| TelemetryError::invalid("timeout"))?;
        for protocol in [
            OtlpProtocol::Grpc,
            OtlpProtocol::HttpBinary,
            OtlpProtocol::HttpJson,
        ] {
            let config = TelemetryOtlpExporterConfig {
                signals: vec![
                    TelemetrySignal::Traces,
                    TelemetrySignal::Metrics,
                    TelemetrySignal::Logs,
                ],
                endpoint: None,
                protocol,
                timeout_secs,
            };
            for endpoint in [
                "http://localhost:4317",
                "https://otel-collector.example.com:4317",
                "HTTPS://otel-collector.example.com:4317",
            ] {
                let _span = build_otlp_span_exporter(endpoint, &config)?;
                let _metrics = build_otlp_metric_exporter(endpoint, &config)?;
                let _logs = build_otlp_log_exporter(endpoint, &config)?;
            }
            for invalid in ["", "   ", "http://local host:4317"] {
                assert!(build_otlp_span_exporter(invalid, &config).is_err());
                assert!(build_otlp_metric_exporter(invalid, &config).is_err());
                assert!(build_otlp_log_exporter(invalid, &config).is_err());
            }
        }
        Ok(())
    }
}
