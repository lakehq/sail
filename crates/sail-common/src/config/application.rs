// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::num::{NonZeroU64, NonZeroUsize};
use std::str::FromStr;

use figment::providers::Env;
use figment::value::{Dict, Empty, Map, Tag, Value};
use figment::{Error, Figment, Metadata, Profile, Provider};
use secrecy::SecretString;
use serde::{Deserialize, Serialize};

use crate::config::loader::{
    ConfigDefinition, deserialize_non_empty_string, deserialize_non_zero, deserialize_unknown_unit,
};
use crate::config::observer::{
    serialize_non_empty_string, serialize_non_zero, serialize_optional_secret, serialize_secret_map,
};
use crate::error::{CommonError, CommonResult};

const APP_CONFIG: &str = include_str!("application.yaml");

pub const SAIL_ENV_VAR_PREFIX: &str = "SAIL_";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub mode: ExecutionMode,
    pub planner: PlannerMode,
    pub runtime: RuntimeConfig,
    pub cluster: ClusterConfig,
    pub execution: ExecutionConfig,
    pub kubernetes: KubernetesConfig,
    pub parquet: ParquetConfig,
    pub catalog: CatalogConfig,
    pub optimizer: OptimizerConfig,
    pub spark: SparkConfig,
    pub flight: FlightConfig,
    pub python: PythonConfig,
    pub telemetry: TelemetryConfig,
    /// Reserved for internal use.
    /// This field ensures that environment variables with prefix `SAIL_INTERNAL_`
    /// can only be used for internal configuration.
    /// Such environment variables are ignored by application configuration.
    #[serde(skip_serializing, deserialize_with = "deserialize_unknown_unit")]
    pub internal: (),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointConfig {
    #[serde(
        serialize_with = "serialize_non_empty_string",
        deserialize_with = "deserialize_non_empty_string"
    )]
    pub path: Option<String>,
}

/// A configuration provider that injects placeholder internal configuration.
struct InternalConfigPlaceholder;

impl Provider for InternalConfigPlaceholder {
    fn metadata(&self) -> Metadata {
        Metadata::named("Internal")
    }

    fn data(&self) -> Result<Map<Profile, Dict>, Error> {
        Ok(Map::from([(
            Profile::Default,
            Dict::from([(
                "internal".to_string(),
                Value::Empty(Tag::Default, Empty::Unit),
            )]),
        )]))
    }
}

impl AppConfig {
    pub fn load() -> CommonResult<Self> {
        // FIXME: Serde aliases conflict when defaults and env vars use different field names.
        //  This causes: `Error: invalid argument: duplicate field...`
        Figment::from(ConfigDefinition::new(APP_CONFIG))
            .merge(InternalConfigPlaceholder)
            .merge(Env::prefixed(SAIL_ENV_VAR_PREFIX).map(|p| p.as_str().replace("__", ".").into()))
            .extract()
            .map_err(|e| CommonError::InvalidArgument(e.to_string()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlannerMode {
    #[default]
    Legacy,
    Unified,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Local,
    #[serde(alias = "local-cluster")]
    LocalCluster,
    #[serde(
        alias = "kubernetes-cluster",
        alias = "k8s-cluster",
        alias = "k8s_cluster",
        alias = "kube-cluster",
        alias = "kube_cluster"
    )]
    KubernetesCluster,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConfig {
    pub stack_size: usize,
    pub memory_pool: MemoryPoolConfig,
    pub temporary_files: TemporaryFilesConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(into = "memory_pool::MemoryPool", from = "memory_pool::MemoryPool")]
pub enum MemoryPoolConfig {
    Unbounded,
    Greedy(GreedyMemoryPoolConfig),
    Fair(FairMemoryPoolConfig),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GreedyMemoryPoolConfig {
    pub max_size: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FairMemoryPoolConfig {
    pub max_size: usize,
}

mod memory_pool {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Type {
        Unbounded,
        Greedy,
        Fair,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct MemoryPool {
        pub r#type: Type,
        pub greedy: super::GreedyMemoryPoolConfig,
        pub fair: super::FairMemoryPoolConfig,
    }

    impl From<MemoryPool> for super::MemoryPoolConfig {
        fn from(value: MemoryPool) -> Self {
            match value.r#type {
                Type::Unbounded => super::MemoryPoolConfig::Unbounded,
                Type::Greedy => super::MemoryPoolConfig::Greedy(value.greedy),
                Type::Fair => super::MemoryPoolConfig::Fair(value.fair),
            }
        }
    }

    impl From<super::MemoryPoolConfig> for MemoryPool {
        fn from(value: super::MemoryPoolConfig) -> Self {
            match value {
                super::MemoryPoolConfig::Unbounded => MemoryPool {
                    r#type: Type::Unbounded,
                    greedy: super::GreedyMemoryPoolConfig { max_size: 0 },
                    fair: super::FairMemoryPoolConfig { max_size: 0 },
                },
                super::MemoryPoolConfig::Greedy(g) => MemoryPool {
                    r#type: Type::Greedy,
                    greedy: g,
                    fair: super::FairMemoryPoolConfig { max_size: 0 },
                },
                super::MemoryPoolConfig::Fair(f) => MemoryPool {
                    r#type: Type::Fair,
                    greedy: super::GreedyMemoryPoolConfig { max_size: 0 },
                    fair: f,
                },
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemporaryFilesConfig {
    pub paths: Vec<String>,
    pub max_size: usize,
    pub compression: TemporaryFileCompression,
}

/// Compression for temporary Arrow IPC spill files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TemporaryFileCompression {
    Uncompressed,
    Lz4Frame,
    Zstd,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    pub enable_tls: bool,
    #[serde(skip_serializing)]
    pub session_id: String,
    pub driver_listen_host: String,
    pub driver_listen_port: u16,
    pub driver_external_host: String,
    pub driver_external_port: u16,
    #[serde(skip_serializing)]
    pub driver_id: u64,
    #[serde(skip_serializing)]
    pub worker_id: u64,
    pub worker_listen_host: String,
    pub worker_listen_port: u16,
    pub worker_external_host: String,
    pub worker_external_port: u16,
    pub worker_initial_count: usize,
    pub worker_max_count: usize,
    pub worker_max_idle_time_secs: u64,
    pub worker_heartbeat_interval_secs: u64,
    pub worker_heartbeat_timeout_secs: u64,
    pub worker_launch_timeout_secs: u64,
    pub worker_launch_retry_strategy: RetryStrategy,
    pub worker_task_slots: usize,
    pub task_launch_timeout_secs: u64,
    pub task_stream_buffer: usize,
    pub task_stream_memory_limit: usize,
    pub shuffle_write_buffer_size: usize,
    pub task_stream_stall_timeout_secs: u64,
    pub task_stream_creation_timeout_secs: u64,
    pub task_max_attempts: usize,
    pub rpc_retry_strategy: RetryStrategy,
    pub shuffle_backend: ShuffleBackend,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    into = "retry_strategy::RetryStrategy",
    from = "retry_strategy::RetryStrategy"
)]
pub enum RetryStrategy {
    Fixed(FixedRetryStrategy),
    ExponentialBackoff(ExponentialBackoffRetryStrategy),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FixedRetryStrategy {
    pub max_count: usize,
    pub delay_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExponentialBackoffRetryStrategy {
    pub max_count: usize,
    pub initial_delay_secs: u64,
    pub max_delay_secs: u64,
    pub factor: u32,
}

mod retry_strategy {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Type {
        Fixed,
        #[serde(alias = "exponential-backoff")]
        ExponentialBackoff,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct RetryStrategy {
        pub r#type: Type,
        pub fixed: super::FixedRetryStrategy,
        pub exponential_backoff: super::ExponentialBackoffRetryStrategy,
    }

    impl From<RetryStrategy> for super::RetryStrategy {
        fn from(value: RetryStrategy) -> Self {
            match value.r#type {
                Type::Fixed => super::RetryStrategy::Fixed(value.fixed),
                Type::ExponentialBackoff => {
                    super::RetryStrategy::ExponentialBackoff(value.exponential_backoff)
                }
            }
        }
    }

    impl From<super::RetryStrategy> for RetryStrategy {
        fn from(value: super::RetryStrategy) -> Self {
            match value {
                super::RetryStrategy::Fixed(f) => RetryStrategy {
                    r#type: Type::Fixed,
                    fixed: f,
                    exponential_backoff: super::ExponentialBackoffRetryStrategy {
                        max_count: 0,
                        initial_delay_secs: 0,
                        max_delay_secs: 0,
                        factor: 0,
                    },
                },
                super::RetryStrategy::ExponentialBackoff(e) => RetryStrategy {
                    r#type: Type::ExponentialBackoff,
                    fixed: super::FixedRetryStrategy {
                        max_count: 0,
                        delay_secs: 0,
                    },
                    exponential_backoff: e,
                },
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    into = "shuffle_backend::ShuffleBackend",
    from = "shuffle_backend::ShuffleBackend"
)]
pub enum ShuffleBackend {
    Flight(FlightShuffleBackend),
    Storage(StorageShuffleBackend),
    Celeborn(CelebornShuffleBackend),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlightShuffleBackend {
    pub compression: ShuffleCompression,
    pub connection_count: NonZeroUsize,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub initial_stream_window_size: Option<u32>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub initial_connection_window_size: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageShuffleBackend {
    #[serde(
        serialize_with = "serialize_non_empty_string",
        deserialize_with = "deserialize_non_empty_string"
    )]
    pub path: Option<String>,
    pub max_file_size: usize,
    pub compression: ShuffleCompression,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CelebornShuffleBackend {
    pub master_endpoints: Vec<String>,
    pub compression: CelebornCompressionCodec,
    pub heartbeat_interval_secs: u64,
    pub endpoint_overrides: Vec<CelebornEndpointOverride>,
    pub partition_split_threshold: i64,
    pub partition_split_mode: CelebornPartitionSplitMode,
}

/// Compression applied to Celeborn push-data batches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum CelebornCompressionCodec {
    None,
    #[default]
    Lz4,
    Zstd {
        level: i8,
    },
}

impl Display for CelebornCompressionCodec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("none"),
            Self::Lz4 => f.write_str("lz4"),
            Self::Zstd { level } => write!(f, "zstd({level})"),
        }
    }
}

impl FromStr for CelebornCompressionCodec {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "none" => Ok(Self::None),
            "lz4" => Ok(Self::Lz4),
            value => value
                .strip_circumfix("zstd(", ')')
                .ok_or_else(|| format!("invalid Celeborn compression codec: {value}"))?
                .parse::<i8>()
                .map_err(|_| format!("invalid Celeborn zstd compression level: {value}"))
                .and_then(|level| {
                    (-5..=22)
                        .contains(&level)
                        .then_some(Self::Zstd { level })
                        .ok_or_else(|| format!("invalid Celeborn zstd compression level: {value}"))
                }),
        }
    }
}

impl TryFrom<String> for CelebornCompressionCodec {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl From<CelebornCompressionCodec> for String {
    fn from(value: CelebornCompressionCodec) -> Self {
        value.to_string()
    }
}

/// The behavior a Celeborn worker uses when a partition exceeds its split threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CelebornPartitionSplitMode {
    Soft,
    Hard,
}

impl std::fmt::Display for CelebornPartitionSplitMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Soft => f.write_str("soft"),
            Self::Hard => f.write_str("hard"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CelebornEndpointOverride {
    pub internal: String,
    pub external: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShuffleCompression {
    None,
    Lz4,
    Zstd,
}

mod shuffle_backend {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Type {
        Flight,
        Storage,
        Celeborn,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ShuffleBackend {
        pub r#type: Type,
        pub flight: super::FlightShuffleBackend,
        pub storage: super::StorageShuffleBackend,
        pub celeborn: super::CelebornShuffleBackend,
    }

    impl From<ShuffleBackend> for super::ShuffleBackend {
        fn from(value: ShuffleBackend) -> Self {
            match value.r#type {
                Type::Flight => super::ShuffleBackend::Flight(value.flight),
                Type::Storage => super::ShuffleBackend::Storage(value.storage),
                Type::Celeborn => super::ShuffleBackend::Celeborn(value.celeborn),
            }
        }
    }

    impl From<super::ShuffleBackend> for ShuffleBackend {
        fn from(value: super::ShuffleBackend) -> Self {
            match value {
                super::ShuffleBackend::Flight(flight) => ShuffleBackend {
                    r#type: Type::Flight,
                    flight,
                    storage: super::StorageShuffleBackend {
                        path: None,
                        max_file_size: 0,
                        compression: super::ShuffleCompression::None,
                    },
                    celeborn: super::CelebornShuffleBackend {
                        master_endpoints: vec![],
                        compression: super::CelebornCompressionCodec::default(),
                        heartbeat_interval_secs: 10,
                        endpoint_overrides: vec![],
                        partition_split_threshold: 1_i64 << 30,
                        partition_split_mode: super::CelebornPartitionSplitMode::Soft,
                    },
                },
                super::ShuffleBackend::Storage(storage) => ShuffleBackend {
                    r#type: Type::Storage,
                    flight: super::FlightShuffleBackend {
                        compression: super::ShuffleCompression::None,
                        connection_count: std::num::NonZeroUsize::MIN,
                        initial_stream_window_size: None,
                        initial_connection_window_size: None,
                    },
                    storage,
                    celeborn: super::CelebornShuffleBackend {
                        master_endpoints: vec![],
                        compression: super::CelebornCompressionCodec::default(),
                        heartbeat_interval_secs: 10,
                        endpoint_overrides: vec![],
                        partition_split_threshold: 1_i64 << 30,
                        partition_split_mode: super::CelebornPartitionSplitMode::Soft,
                    },
                },
                super::ShuffleBackend::Celeborn(celeborn) => ShuffleBackend {
                    r#type: Type::Celeborn,
                    flight: super::FlightShuffleBackend {
                        compression: super::ShuffleCompression::None,
                        connection_count: std::num::NonZeroUsize::MIN,
                        initial_stream_window_size: None,
                        initial_connection_window_size: None,
                    },
                    storage: super::StorageShuffleBackend {
                        path: None,
                        max_file_size: 0,
                        compression: super::ShuffleCompression::None,
                    },
                    celeborn,
                },
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionConfig {
    pub batch_size: usize,
    pub default_parallelism: usize,
    pub collect_statistics: bool,
    pub use_row_number_estimates_to_optimize_partitioning: bool,
    pub file_listing_cache: FileListingCacheConfig,
    pub delta_snapshot_cache: DeltaSnapshotCacheConfig,
    pub iceberg_metadata_cache: IcebergMetadataCacheConfig,
    pub iceberg_statistics: IcebergStatisticsConfig,
    pub checkpoint: CheckpointConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileListingCacheConfig {
    pub r#type: CacheType,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub ttl: Option<u64>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub max_entries: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeltaSnapshotCacheConfig {
    pub r#type: CacheType,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub ttl: Option<u64>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub max_entries: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergMetadataCacheConfig {
    pub r#type: CacheType,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub ttl: Option<u64>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub max_entries: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IcebergFallbackOperation {
    Append,
    Replace,
    Delete,
    Overwrite,
}

#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum IcebergRewriteStatisticsMode {
    #[default]
    Auto,
    Inherit,
    Refresh,
    None,
}

fn deserialize_non_negative_f64<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = f64::deserialize(deserializer)?;
    if !value.is_finite() || value < 0.0 {
        return Err(serde::de::Error::custom(format!(
            "expected a finite non-negative number, got {value}"
        )));
    }
    Ok(value)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergStatisticsConfig {
    #[serde(deserialize_with = "deserialize_non_negative_f64")]
    pub puffin_ndv_max_row_drift: f64,
    pub puffin_ndv_fallback_operations: Vec<IcebergFallbackOperation>,
    pub rewrite_data_files_mode: IcebergRewriteStatisticsMode,
    pub collect_on_write: bool,
    pub collect_on_write_min_rows: u64,
    pub collect_on_write_max_columns: usize,
    pub collect_on_write_max_value_bytes: usize,
}

impl Default for IcebergStatisticsConfig {
    fn default() -> Self {
        Self {
            puffin_ndv_max_row_drift: 0.1,
            puffin_ndv_fallback_operations: vec![
                IcebergFallbackOperation::Append,
                IcebergFallbackOperation::Replace,
                IcebergFallbackOperation::Delete,
            ],
            rewrite_data_files_mode: IcebergRewriteStatisticsMode::Auto,
            collect_on_write: false,
            collect_on_write_min_rows: 10_000,
            collect_on_write_max_columns: 64,
            collect_on_write_max_value_bytes: 16_384,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KubernetesConfig {
    pub image: String,
    pub image_pull_policy: String,
    pub namespace: String,
    pub driver_pod_name: String,
    pub worker_pod_name_prefix: String,
    pub worker_service_account_name: String,
    pub worker_pod_template: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParquetConfig {
    pub enable_page_index: bool,
    pub pruning: bool,
    pub skip_metadata: bool,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub metadata_size_hint: Option<usize>,
    pub pushdown_filters: bool,
    pub reorder_filters: bool,
    pub force_filter_selections: bool,
    pub schema_force_view_types: bool,
    pub binary_as_string: bool,
    pub max_predicate_cache_size: usize,
    pub max_in_list_size: usize,
    pub data_page_size_limit: usize,
    pub writer_version: String,
    pub skip_arrow_metadata: bool,
    pub compression: String,
    pub dictionary_enabled: bool,
    pub dictionary_page_size_limit: usize,
    pub statistics_enabled: String,
    pub max_row_group_size: usize,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub max_row_group_bytes: Option<usize>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub column_index_truncate_length: Option<usize>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub statistics_truncate_length: Option<usize>,
    pub data_page_row_count_limit: usize,
    pub bloom_filter_on_read: bool,
    pub bloom_filter_on_write: bool,
    pub bloom_filter_fpp: f64,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub bloom_filter_ndv: Option<u64>,
    pub max_open_files_per_task: NonZeroUsize,
    pub write_success_file: bool,
    pub max_records_per_file: i64,
    pub content_defined_chunking: ParquetCdcConfig,
    pub file_statistics_cache: FileStatisticsCacheConfig,
    pub file_metadata_cache: FileMetadataCacheConfig,
    pub file_range_cache: FileRangeCacheConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParquetCdcConfig {
    pub enabled: bool,
    pub min_chunk_size: usize,
    pub max_chunk_size: usize,
    pub norm_level: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileStatisticsCacheConfig {
    pub r#type: CacheType,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub ttl: Option<u64>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub max_entries: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileMetadataCacheConfig {
    pub r#type: CacheType,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub ttl: Option<u64>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub size_limit: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRangeCacheConfig {
    pub r#type: CacheType,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub ttl: Option<u64>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub size_limit: Option<u64>,
    #[serde(
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub max_entry_size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheType {
    None,
    Global,
    Session,
}

fn default_catalog_cache_type() -> CacheType {
    CacheType::None
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogCacheConfig {
    #[serde(default = "default_catalog_cache_type")]
    pub database_cache_type: CacheType,
    #[serde(
        default,
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub database_cache_size: Option<usize>,
    #[serde(
        default,
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub database_cache_ttl_secs: Option<u64>,
    #[serde(default = "default_catalog_cache_type")]
    pub table_cache_type: CacheType,
    #[serde(
        default,
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub table_cache_size: Option<usize>,
    #[serde(
        default,
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub table_cache_ttl_secs: Option<u64>,
    #[serde(default = "default_catalog_cache_type")]
    pub view_cache_type: CacheType,
    #[serde(
        default,
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub view_cache_size: Option<usize>,
    #[serde(
        default,
        serialize_with = "serialize_non_zero",
        deserialize_with = "deserialize_non_zero"
    )]
    pub view_cache_ttl_secs: Option<u64>,
}

impl Default for CatalogCacheConfig {
    fn default() -> Self {
        Self {
            database_cache_type: CacheType::None,
            database_cache_size: None,
            database_cache_ttl_secs: None,
            table_cache_type: CacheType::None,
            table_cache_size: None,
            table_cache_ttl_secs: None,
            view_cache_type: CacheType::None,
            view_cache_size: None,
            view_cache_ttl_secs: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogConfig {
    #[serde(
        serialize_with = "serialize_non_empty_string",
        deserialize_with = "deserialize_non_empty_string"
    )]
    pub default_catalog: Option<String>,
    pub default_database: Vec<String>,
    pub global_temporary_database: Vec<String>,
    pub list: Vec<CatalogType>,
    pub system: SystemCatalogConfig,
}

/// Configuration for the local materialized system catalog store.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    into = "system_catalog::SystemCatalog",
    from = "system_catalog::SystemCatalog"
)]
pub struct SystemCatalogConfig {
    pub store: SystemCatalogStore,
}

#[derive(Debug, Clone)]
pub enum SystemCatalogStore {
    Memory,
    Disk { path: String },
}

mod system_catalog {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Store {
        Memory,
        Disk,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Disk {
        pub path: String,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct SystemCatalog {
        pub store: Store,
        pub disk: Disk,
    }

    impl From<SystemCatalog> for super::SystemCatalogConfig {
        fn from(value: SystemCatalog) -> Self {
            let store = match value.store {
                Store::Memory => super::SystemCatalogStore::Memory,
                Store::Disk => super::SystemCatalogStore::Disk {
                    path: value.disk.path,
                },
            };
            Self { store }
        }
    }

    impl From<super::SystemCatalogConfig> for SystemCatalog {
        fn from(value: super::SystemCatalogConfig) -> Self {
            match value.store {
                super::SystemCatalogStore::Memory => Self {
                    store: Store::Memory,
                    disk: Disk {
                        path: String::new(),
                    },
                },
                super::SystemCatalogStore::Disk { path } => Self {
                    store: Store::Disk,
                    disk: Disk { path },
                },
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OptimizerConfig {
    pub enable_join_reorder: bool,
    pub enable_join_swap: bool,
    pub prefer_hash_join: bool,
    pub enable_window_topn: bool,
    pub share_cte_definitions: bool,
    pub expand_views_at_output: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OneLakeApi {
    Delta,
    #[default]
    Iceberg,
}

/// OAuth 2.0 client credentials configuration for an Iceberg REST catalog.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergRestOAuthConfig {
    /// Optional OAuth 2.0 client ID for the client credentials flow. Requires
    /// `oauth_client_secret`. Omit for secret-only OAuth endpoints such as
    /// Snowflake Horizon Catalog.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oauth_client_id: Option<String>,
    /// OAuth 2.0 client secret for the client credentials flow, or a
    /// secret-only credential such as a Snowflake Horizon Programmatic Access
    /// Token. Cannot be combined with bearer token or HTTP Basic options.
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_secret"
    )]
    pub oauth_client_secret: Option<SecretString>,
    /// OAuth 2.0 token endpoint URI (equivalent to Iceberg
    /// `oauth2-server-uri`). Defaults to `<uri>/v1/oauth/tokens` when
    /// omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oauth_server_uri: Option<String>,
    /// Optional OAuth 2.0 `scope` parameter sent in the token request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oauth_scope: Option<String>,
    /// Optional OAuth 2.0 `audience` parameter sent in the token request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oauth_audience: Option<String>,
    /// Optional OAuth 2.0 `resource` parameter sent in the token request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oauth_resource: Option<String>,
}

/// Credentials for a single Unity Catalog provider.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UnityCatalogAuth {
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_secret"
    )]
    pub token: Option<SecretString>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_secret"
    )]
    pub client_secret: Option<SecretString>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authority_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authority_host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub federated_token_file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msi_endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msi_resource_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub use_azure_cli: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CatalogType {
    Memory {
        name: String,
        initial_database: Vec<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        initial_database_comment: Option<String>,
    },
    #[serde(alias = "iceberg-rest")]
    IcebergRest {
        // TODO: Update configuration according to:
        //  https://iceberg.apache.org/docs/nightly/spark-configuration/#catalog-configuration
        name: String,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        warehouse: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        namespace_separator: Option<String>,
        /// Maximum number of items requested per page for paginated Iceberg REST list
        /// endpoints (equivalent to Iceberg `rest-page-size`).
        #[serde(skip_serializing_if = "Option::is_none")]
        rest_page_size: Option<i32>,
        /// The value of the `X-Iceberg-Access-Delegation` header sent when loading a table
        /// (and when creating or staging a table if `vended_credentials` is `true`). When
        /// `vended_credentials` is `true`, defaults to `vended-credentials` unless overridden
        /// (set to empty or `none` to omit the header). When `vended_credentials` is `false`,
        /// `/v1/config` `access-delegation` defaults and overrides are ignored and the header
        /// is only sent on table loads if explicitly configured to a non-empty value other
        /// than `none`.
        #[serde(skip_serializing_if = "Option::is_none")]
        access_delegation: Option<String>,
        /// Bearer token for authentication. `oauth_access_token` is accepted as
        /// a deprecated alias.
        #[serde(
            alias = "oauth_access_token",
            skip_serializing_if = "Option::is_none",
            serialize_with = "serialize_optional_secret"
        )]
        bearer_access_token: Option<SecretString>,
        /// Path to a file holding the bearer token. When set, the token is
        /// re-read from this file for every request, so a rotated token (for
        /// example a kubelet-projected service account token) is picked up
        /// without restarting the server. Takes precedence over
        /// `bearer_access_token`. The path is not a secret, so it is kept as a
        /// plain string.
        #[serde(skip_serializing_if = "Option::is_none")]
        bearer_access_token_file: Option<String>,
        #[serde(flatten)]
        oauth: Box<IcebergRestOAuthConfig>,
        /// User name for HTTP Basic authentication, which some REST catalog
        /// servers accept instead of a token. Must be set together with
        /// `password` and cannot be combined with the token options.
        /// The user name is not a secret, so it is kept as a plain string.
        #[serde(skip_serializing_if = "Option::is_none")]
        username: Option<String>,
        /// Password for HTTP Basic authentication. Must be set together with
        /// `username`.
        #[serde(
            skip_serializing_if = "Option::is_none",
            serialize_with = "serialize_optional_secret"
        )]
        password: Option<SecretString>,
        /// Signs every request with AWS Signature Version 4, for example for the
        /// Amazon S3 Tables or RustFS Iceberg REST endpoints.
        #[serde(skip_serializing_if = "Option::is_none")]
        sigv4_enabled: Option<bool>,
        /// The SigV4 signing region. Defaults to the AWS region provider chain.
        #[serde(skip_serializing_if = "Option::is_none")]
        signing_region: Option<String>,
        /// The SigV4 signing name, such as `s3tables` or `s3`. Defaults to `execute-api`.
        #[serde(skip_serializing_if = "Option::is_none")]
        signing_name: Option<String>,
        /// Custom HTTP headers sent on Iceberg REST catalog requests, including
        /// `/v1/config` and same-origin OAuth 2.0 token requests (for example
        /// `Polaris-Realm` for Apache Polaris).
        #[serde(
            default,
            skip_serializing_if = "BTreeMap::is_empty",
            serialize_with = "serialize_secret_map"
        )]
        headers: BTreeMap<String, SecretString>,
        #[serde(default)]
        vended_credentials: bool,
        #[serde(flatten)]
        cache: CatalogCacheConfig,
    },
    Unity {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        uri: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        default_catalog: Option<String>,
        #[serde(flatten)]
        auth: UnityCatalogAuth,
        /// The value of the `User-Agent` header of the requests to the catalog.
        /// Defaults to `Sail/<version> Delta Spark`.
        #[serde(skip_serializing_if = "Option::is_none")]
        user_agent: Option<String>,
        #[serde(default)]
        vended_credentials: bool,
        #[serde(flatten)]
        cache: CatalogCacheConfig,
    },
    #[serde(alias = "onelake")]
    OneLake {
        name: String,
        url: String,
        #[serde(default)]
        api: OneLakeApi,
        #[serde(
            skip_serializing_if = "Option::is_none",
            serialize_with = "serialize_optional_secret"
        )]
        bearer_token: Option<SecretString>,
        #[serde(default)]
        vended_credentials: bool,
        #[serde(flatten)]
        cache: CatalogCacheConfig,
    },
    Glue {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        catalog_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint_url: Option<String>,
        #[serde(default)]
        vended_credentials: bool,
        #[serde(flatten)]
        cache: CatalogCacheConfig,
    },
    #[serde(alias = "hms", alias = "hive-metastore")]
    HiveMetastore {
        name: String,
        uris: Vec<String>,
        version: Option<String>,
        thrift_transport: Option<String>,
        auth: Option<String>,
        kerberos_service_principal: Option<String>,
        min_sasl_qop: Option<String>,
        connect_timeout_secs: Option<u64>,
        #[serde(default)]
        vended_credentials: bool,
        #[serde(flatten)]
        cache: CatalogCacheConfig,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SparkConfig {
    pub session_timeout_secs: u64,
    pub execution_heartbeat_interval_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PythonConfig {
    pub data_source_write_channel_capacity: usize,
    pub data_source_slow_write_warn_ms: u64,
    pub data_source_slow_read_warn_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlightConfig {
    pub session_timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    pub exporter: TelemetryExporterConfig,
    pub traces_export_interval_secs: NonZeroU64,
    pub metrics_export_interval_secs: NonZeroU64,
    pub metrics_collection_interval_secs: NonZeroU64,
    pub logs_export_interval_secs: NonZeroU64,
    pub logs_export_max_queue_size: NonZeroUsize,
    pub logs_export_batch_size: NonZeroUsize,
}

impl TelemetryConfig {
    pub fn disable(&mut self) {
        self.exporter.otlp.signals.clear();
        self.exporter.system.signals.clear();
    }

    pub fn export_traces(&self) -> bool {
        self.exporter.otlp.exports_signal(TelemetrySignal::Traces)
    }

    pub fn export_metrics(&self) -> bool {
        self.exporter.otlp.exports_signal(TelemetrySignal::Metrics)
            || self
                .exporter
                .system
                .exports_signal(SystemTelemetrySignal::Metrics)
    }

    pub fn export_logs(&self) -> bool {
        self.exporter.otlp.exports_signal(TelemetrySignal::Logs)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryExporterConfig {
    pub otlp: TelemetryOtlpExporterConfig,
    pub system: TelemetrySystemExporterConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TelemetrySignal {
    Traces,
    Metrics,
    Logs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemTelemetrySignal {
    Metrics,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetrySystemExporterConfig {
    pub signals: Vec<SystemTelemetrySignal>,
}

impl TelemetrySystemExporterConfig {
    pub fn exports_signal(&self, signal: SystemTelemetrySignal) -> bool {
        self.signals.contains(&signal)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryOtlpExporterConfig {
    pub signals: Vec<TelemetrySignal>,
    #[serde(
        serialize_with = "serialize_non_empty_string",
        deserialize_with = "deserialize_non_empty_string"
    )]
    pub endpoint: Option<String>,
    pub protocol: OtlpProtocol,
    pub timeout_secs: NonZeroU64,
}

impl TelemetryOtlpExporterConfig {
    pub fn exports_signal(&self, signal: TelemetrySignal) -> bool {
        self.signals.contains(&signal)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OtlpProtocol {
    Grpc,
    #[serde(
        rename = "http/protobuf",
        alias = "http_protobuf",
        alias = "http-protobuf",
        alias = "http_binary",
        alias = "http-binary"
    )]
    HttpBinary,
    #[serde(rename = "http/json", alias = "http_json", alias = "http-json")]
    HttpJson,
}

/// Environment variables for application cluster configuration.
pub struct ClusterConfigEnv;

macro_rules! define_cluster_config_env {
    ($($name:ident),* $(,)?) => {
        $(pub const $name: &'static str = concat!("SAIL_CLUSTER__", stringify!($name));)*
    };
}

impl ClusterConfigEnv {
    define_cluster_config_env! {
        ENABLE_TLS,
        SESSION_ID,
        DRIVER_EXTERNAL_HOST,
        DRIVER_EXTERNAL_PORT,
        DRIVER_ID,
        WORKER_ID,
        WORKER_LISTEN_HOST,
        WORKER_EXTERNAL_HOST,
        WORKER_HEARTBEAT_INTERVAL_SECS,
        TASK_STREAM_BUFFER,
        TASK_STREAM_MEMORY_LIMIT,
        SHUFFLE_WRITE_BUFFER_SIZE,
        TASK_STREAM_STALL_TIMEOUT_SECS,
        TASK_STREAM_CREATION_TIMEOUT_SECS,
        RPC_RETRY_STRATEGY,
        SHUFFLE_BACKEND__TYPE,
        SHUFFLE_BACKEND__FLIGHT__COMPRESSION,
        SHUFFLE_BACKEND__FLIGHT__CONNECTION_COUNT,
        SHUFFLE_BACKEND__FLIGHT__INITIAL_STREAM_WINDOW_SIZE,
        SHUFFLE_BACKEND__FLIGHT__INITIAL_CONNECTION_WINDOW_SIZE,
        SHUFFLE_BACKEND__STORAGE__PATH,
        SHUFFLE_BACKEND__STORAGE__MAX_FILE_SIZE,
        SHUFFLE_BACKEND__STORAGE__COMPRESSION,
        SHUFFLE_BACKEND__CELEBORN__MASTER_ENDPOINTS,
        SHUFFLE_BACKEND__CELEBORN__COMPRESSION,
        SHUFFLE_BACKEND__CELEBORN__HEARTBEAT_INTERVAL_SECS,
        SHUFFLE_BACKEND__CELEBORN__ENDPOINT_OVERRIDES,
        SHUFFLE_BACKEND__CELEBORN__PARTITION_SPLIT_THRESHOLD,
        SHUFFLE_BACKEND__CELEBORN__PARTITION_SPLIT_MODE,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use figment::Figment;
    use serde::Deserialize;

    use super::{
        APP_CONFIG, AppConfig, CelebornCompressionCodec, IcebergFallbackOperation,
        IcebergRewriteStatisticsMode, IcebergStatisticsConfig, InternalConfigPlaceholder,
        OtlpProtocol, SystemTelemetrySignal, TelemetryConfig, TelemetrySignal,
    };
    use crate::config::loader::ConfigDefinition;

    fn default_telemetry_config() -> Result<TelemetryConfig, Box<dyn std::error::Error>> {
        let config: AppConfig = Figment::from(ConfigDefinition::new(APP_CONFIG))
            .merge(InternalConfigPlaceholder)
            .extract()?;
        Ok(config.telemetry)
    }

    #[test]
    fn parses_celeborn_compression() {
        assert_eq!("none".parse(), Ok(CelebornCompressionCodec::None));
        assert_eq!("lz4".parse(), Ok(CelebornCompressionCodec::Lz4));
        assert_eq!(
            "zstd(1)".parse(),
            Ok(CelebornCompressionCodec::Zstd { level: 1 })
        );
        assert!("zstd".parse::<CelebornCompressionCodec>().is_err());
        assert_eq!(
            "zstd(-5)".parse(),
            Ok(CelebornCompressionCodec::Zstd { level: -5 })
        );
        assert!("zstd(-6)".parse::<CelebornCompressionCodec>().is_err());
        assert!("zstd(127)".parse::<CelebornCompressionCodec>().is_err());
    }

    #[test]
    fn telemetry_config_signals() -> Result<(), Box<dyn std::error::Error>> {
        let mut config = default_telemetry_config()?;
        assert!(!config.export_traces());
        assert!(!config.export_metrics());
        assert!(!config.export_logs());

        config.exporter.otlp.signals = vec![TelemetrySignal::Traces];
        config.exporter.system.signals = vec![SystemTelemetrySignal::Metrics];
        assert!(config.export_traces());
        assert!(config.export_metrics());
        assert!(!config.export_logs());
        assert!(
            !config
                .exporter
                .otlp
                .exports_signal(TelemetrySignal::Metrics)
        );

        config.disable();
        assert!(!config.export_traces());
        assert!(!config.export_metrics());
        assert!(!config.export_logs());
        Ok(())
    }

    #[test]
    fn parses_otlp_protocol_aliases_and_system_signals() -> Result<(), Box<dyn std::error::Error>> {
        #[derive(serde::Serialize, Deserialize)]
        struct Wrapper<T> {
            value: T,
        }

        for (raw, expected) in [
            ("grpc", OtlpProtocol::Grpc),
            ("http_binary", OtlpProtocol::HttpBinary),
            ("http-binary", OtlpProtocol::HttpBinary),
            ("http_protobuf", OtlpProtocol::HttpBinary),
            ("http-protobuf", OtlpProtocol::HttpBinary),
            ("http/protobuf", OtlpProtocol::HttpBinary),
            ("http_json", OtlpProtocol::HttpJson),
            ("http-json", OtlpProtocol::HttpJson),
            ("http/json", OtlpProtocol::HttpJson),
        ] {
            let parsed: Wrapper<OtlpProtocol> = toml::from_str(&format!("value = \"{raw}\""))?;
            assert_eq!(parsed.value, expected);
            let value: figment::value::Value = raw.parse()?;
            let figment_parsed: Wrapper<OtlpProtocol> =
                Figment::from(figment::providers::Serialized::default("value", value)).extract()?;
            assert_eq!(figment_parsed.value, expected);
        }

        assert_eq!(
            toml::to_string(&Wrapper {
                value: OtlpProtocol::HttpBinary
            })?
            .trim(),
            "value = \"http/protobuf\""
        );
        assert_eq!(
            toml::to_string(&Wrapper {
                value: OtlpProtocol::HttpJson
            })?
            .trim(),
            "value = \"http/json\""
        );

        assert!(toml::from_str::<Wrapper<SystemTelemetrySignal>>("value = \"metrics\"").is_ok());
        assert!(toml::from_str::<Wrapper<SystemTelemetrySignal>>("value = \"traces\"").is_err());
        assert!(toml::from_str::<Wrapper<SystemTelemetrySignal>>("value = \"logs\"").is_err());
        assert!(toml::from_str::<Wrapper<NonZeroU64>>("value = 0").is_err());
        Ok(())
    }

    #[test]
    fn parquet_metadata_cache_limit() -> Result<(), Box<dyn std::error::Error>> {
        let defaults =
            Figment::from(ConfigDefinition::new(APP_CONFIG)).merge(InternalConfigPlaceholder);
        let config: AppConfig = defaults.extract()?;
        assert_eq!(config.parquet.file_metadata_cache.size_limit, Some(1 << 30));

        let config: AppConfig = defaults
            .merge(("parquet.file_metadata_cache.size_limit", 0))
            .extract()?;
        assert_eq!(config.parquet.file_metadata_cache.size_limit, None);
        Ok(())
    }

    #[test]
    fn loads_iceberg_statistics_defaults_and_validates_values()
    -> Result<(), Box<dyn std::error::Error>> {
        let config: AppConfig = Figment::from(ConfigDefinition::new(APP_CONFIG))
            .merge(InternalConfigPlaceholder)
            .extract()?;
        assert_eq!(
            config.execution.iceberg_statistics,
            IcebergStatisticsConfig::default()
        );
        assert!(!config.execution.iceberg_statistics.collect_on_write);

        let invalid = toml::from_str::<IcebergStatisticsConfig>(
            r#"
            puffin_ndv_max_row_drift = -0.1
            puffin_ndv_fallback_operations = ["append"]
            rewrite_data_files_mode = "auto"
            collect_on_write = true
            collect_on_write_min_rows = 10000
            collect_on_write_max_columns = 64
            collect_on_write_max_value_bytes = 16384
            "#,
        );
        assert!(invalid.is_err());

        let parsed = toml::from_str::<IcebergStatisticsConfig>(
            r#"
            puffin_ndv_max_row_drift = 0.25
            puffin_ndv_fallback_operations = ["append", "replace", "overwrite"]
            rewrite_data_files_mode = "refresh"
            collect_on_write = true
            collect_on_write_min_rows = 500
            collect_on_write_max_columns = 32
            collect_on_write_max_value_bytes = 4096
            "#,
        )?;
        assert_eq!(parsed.puffin_ndv_max_row_drift, 0.25);
        assert_eq!(
            parsed.puffin_ndv_fallback_operations,
            vec![
                IcebergFallbackOperation::Append,
                IcebergFallbackOperation::Replace,
                IcebergFallbackOperation::Overwrite,
            ]
        );
        assert_eq!(
            parsed.rewrite_data_files_mode,
            IcebergRewriteStatisticsMode::Refresh
        );
        assert!(parsed.collect_on_write);
        assert_eq!(parsed.collect_on_write_min_rows, 500);
        assert_eq!(parsed.collect_on_write_max_columns, 32);
        assert_eq!(parsed.collect_on_write_max_value_bytes, 4096);
        Ok(())
    }
}
