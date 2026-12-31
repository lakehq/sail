// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroU64;

use datafusion::catalog::Session;
use datafusion::prelude::SessionConfig;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::session::config::SessionConfigService;
pub(crate) use sail_data_source::options::{BuildPartialOptions, PartialOptions, ResolveOptions};
use serde::{Deserialize, Serialize};

use crate::error::{DataSourceError, DataSourceResult};

pub mod r#gen {
    include!(concat!(env!("OUT_DIR"), "/options/delta.rs"));
}

pub(crate) mod parsers {
    pub(crate) use sail_data_source::options::parsers::*;

    pub(crate) use super::{
        parse_delta_log_replay_strategy, parse_explicit_bool, parse_explicit_compression,
        parse_explicit_i64, parse_explicit_string, parse_optional_compression, parse_txn_version,
    };
}

pub(crate) const PARQUET_WRITER_VERSION: &str = "parquet.writer.version";
pub(crate) const STRING_PREFIX_LENGTH: &str = "spark.databricks.io.skipping.stringPrefixLength";
const PARQUET_COMPRESSION_CODEC_CONFIG: &str = "spark.sql.parquet.compression.codec";
const MAX_RECORDS_PER_FILE_CONFIG: &str = "spark.sql.files.maxRecordsPerFile";

const USER_METADATA_CONFIG: &str = "spark.databricks.delta.commitInfo.userMetadata";
const REPLACE_WHERE_CHECK_CONFIG: &str =
    "spark.databricks.delta.replaceWhere.constraintCheck.enabled";
const ALLOW_SYNC_IDENTITY_TO_LOWER_HIGH_WATER_MARK_CONFIG: &str =
    "spark.databricks.delta.identityColumn.allowSyncIdentityToLowerHighWaterMark.enabled";

const ALL_FILES_IN_CRC: [&str; 3] = [
    "spark.databricks.delta.allFilesInCrc.enabled",
    "spark.databricks.delta.allFilesInCrc.thresholdNumFiles",
    "spark.databricks.delta.allFilesInCrc.thresholdIndexedCols",
];

#[derive(Debug, Clone, Copy)]
pub(crate) struct AllFilesInCrc {
    pub max_files: i64,
    pub max_indexed_cols: u64,
}

impl AllFilesInCrc {
    pub fn from_session(config: &SessionConfig) -> datafusion_common::Result<Option<Self>> {
        let Some(service) = config.get_extension::<SessionConfigService>() else {
            return Ok(None);
        };
        let values = service.get_options(&ALL_FILES_IN_CRC)?;
        let invalid = |i: usize| {
            datafusion_common::DataFusionError::Plan(format!(
                "Invalid value for {}: {}",
                ALL_FILES_IN_CRC[i],
                values[i].as_deref().unwrap_or_default()
            ))
        };
        if !values[0]
            .as_deref()
            .unwrap_or("false")
            .to_ascii_lowercase()
            .parse::<bool>()
            .map_err(|_| invalid(0))?
        {
            return Ok(None);
        }
        let threshold = |i: usize, default: u32| {
            values[i].as_deref().map_or(Ok(default), |raw| {
                raw.parse::<u32>().map_err(|_| invalid(i))
            })
        };
        Ok(Some(Self {
            max_files: i64::from(threshold(1, 50)?),
            max_indexed_cols: u64::from(threshold(2, 32)?),
        }))
    }
}

pub(crate) fn session_backfill_max_files(
    config: &SessionConfig,
) -> datafusion_common::Result<usize> {
    // DeltaSQLConf.DELTA_BACKFILL_MAX_NUM_FILES_PER_COMMIT falls back to the
    // older row-tracking-specific setting.
    if let Some(service) = config.get_extension::<SessionConfigService>() {
        for key in [
            "spark.databricks.delta.backfill.maxNumFiles",
            "spark.databricks.delta.rowTracking.backfill.maxNumFiles",
        ] {
            if let Some(value) = service.get_option(key)? {
                return value
                    .parse::<i32>()
                    .ok()
                    .filter(|v| *v > 0)
                    .map(|v| v as usize)
                    .ok_or_else(|| {
                        datafusion_common::DataFusionError::Plan(format!(
                            "{key} must be a positive integer, got: {value}"
                        ))
                    });
            }
        }
    }
    Ok(22_000)
}

pub(crate) fn session_replace_where_constraint_check(
    config: &SessionConfig,
) -> datafusion_common::Result<bool> {
    session_bool(config, REPLACE_WHERE_CHECK_CONFIG, true)
}

pub(crate) fn session_allow_sync_identity_to_lower_high_water_mark(
    config: &SessionConfig,
) -> datafusion_common::Result<bool> {
    session_bool(
        config,
        ALLOW_SYNC_IDENTITY_TO_LOWER_HIGH_WATER_MARK_CONFIG,
        false,
    )
}

pub(crate) fn session_bool(
    config: &SessionConfig,
    key: &str,
    default: bool,
) -> datafusion_common::Result<bool> {
    let value = match config.get_extension::<SessionConfigService>() {
        Some(service) => service.get_option(key)?,
        None => None,
    };
    value
        .map(|value| {
            value.to_ascii_lowercase().parse::<bool>().map_err(|_| {
                datafusion_common::DataFusionError::Plan(format!(
                    "{key} must be a boolean, got: {value}"
                ))
            })
        })
        .transpose()
        .map(|value| value.unwrap_or(default))
}

pub(crate) fn session_user_metadata(
    config: &SessionConfig,
) -> datafusion_common::Result<Option<String>> {
    match config.get_extension::<SessionConfigService>() {
        Some(service) => service.get_option(USER_METADATA_CONFIG),
        None => Ok(None),
    }
}

pub(crate) fn parse_explicit_bool(key: &str, value: &str) -> DataSourceResult<Option<bool>> {
    sail_data_source::options::parsers::parse_bool(key, value).map(Some)
}

pub(crate) fn parse_explicit_string(_key: &str, value: &str) -> DataSourceResult<Option<String>> {
    // An empty string is an explicit value that overrides the session default.
    Ok(Some(value.to_string()))
}

pub(crate) fn parse_explicit_i64(key: &str, value: &str) -> DataSourceResult<Option<i64>> {
    sail_data_source::options::parsers::parse_i64(key, value).map(Some)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeltaCompressionCodec {
    Uncompressed,
    #[default]
    Snappy,
    Gzip,
    Brotli,
    Lz4Raw,
    Zstd,
}

impl DeltaCompressionCodec {
    pub(crate) fn parse(key: &str, value: &str) -> DataSourceResult<Self> {
        match value.to_ascii_lowercase().as_str() {
            "uncompressed" | "none" => Ok(Self::Uncompressed),
            "snappy" => Ok(Self::Snappy),
            "gzip" => Ok(Self::Gzip),
            "brotli" => Ok(Self::Brotli),
            // parquet-rs emits one Hadoop LZ4 block per page. Large pages exceed
            // Hadoop's default 256 KiB decompression buffer, so use standard LZ4_RAW.
            "lz4" | "lz4_raw" => Ok(Self::Lz4Raw),
            "zstd" => Ok(Self::Zstd),
            _ => Err(DataSourceError::InvalidOption {
                key: key.to_string(),
                value: value.to_string(),
                cause: Some(
                    "expected one of: uncompressed, none, snappy, gzip, brotli, lz4, lz4_raw, zstd"
                        .to_string(),
                ),
            }),
        }
    }

    pub(crate) fn into_parquet_compression(self) -> Compression {
        match self {
            Self::Uncompressed => Compression::UNCOMPRESSED,
            Self::Snappy => Compression::SNAPPY,
            Self::Gzip => Compression::GZIP(GzipLevel::default()),
            Self::Brotli => Compression::BROTLI(BrotliLevel::default()),
            Self::Lz4Raw => Compression::LZ4_RAW,
            Self::Zstd => Compression::ZSTD(ZstdLevel::default()),
        }
    }
}

pub(crate) fn parse_optional_compression(
    key: &str,
    value: &str,
) -> DataSourceResult<Option<DeltaCompressionCodec>> {
    if value.is_empty() {
        return Ok(None);
    }
    DeltaCompressionCodec::parse(key, value).map(Some)
}

pub(crate) fn parse_explicit_compression(
    key: &str,
    value: &str,
) -> DataSourceResult<Option<DeltaCompressionCodec>> {
    DeltaCompressionCodec::parse(key, value).map(Some)
}

pub(crate) fn parse_txn_version(key: &str, value: &str) -> DataSourceResult<Option<i64>> {
    value
        .parse::<i64>()
        .ok()
        .filter(|v| *v >= 0)
        .map(Some)
        .ok_or_else(|| DataSourceError::InvalidOption {
            key: key.to_string(),
            value: value.to_string(),
            cause: Some("must be a non-negative integer".to_string()),
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DeltaLogReplayStrategy {
    #[default]
    Auto,
    Sort,
    Hash,
}

pub fn parse_delta_log_replay_strategy(
    key: &str,
    value: &str,
) -> DataSourceResult<DeltaLogReplayStrategy> {
    match value.to_ascii_lowercase().as_str() {
        "auto" => Ok(DeltaLogReplayStrategy::Auto),
        "sort" => Ok(DeltaLogReplayStrategy::Sort),
        "hash" => Ok(DeltaLogReplayStrategy::Hash),
        _ => Err(DataSourceError::InvalidOption {
            key: key.to_string(),
            value: value.to_string(),
            cause: None,
        }),
    }
}

/// Parse the persisted options that will be applied to subsequent catalog reads and writes.
pub(crate) fn validate_table_options(properties: &[(String, String)]) -> DataSourceResult<()> {
    let layer = OptionLayer::TablePropertyList {
        items: properties.to_vec(),
    };
    let _: r#gen::DeltaReadPartialOptions = layer.clone().build_partial_options()?;
    let _: r#gen::DeltaWritePartialOptions = layer.build_partial_options()?;
    Ok(())
}

impl r#gen::DeltaReadOptions {
    pub(crate) fn resolve_option_layers(options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = r#gen::DeltaReadPartialOptions::initialize();
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

impl ResolveOptions for r#gen::DeltaReadOptions {
    fn resolve(_ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        Self::resolve_option_layers(options)
    }
}

impl r#gen::DeltaWriteOptions {
    /// Construct default write options for pure read-side log replay without consulting
    /// write-only session configs.
    pub(crate) fn with_log_replay_strategy(
        strategy: DeltaLogReplayStrategy,
    ) -> DataSourceResult<Self> {
        let mut options = r#gen::DeltaWritePartialOptions::initialize().finalize()?;
        options.delta_log_replay_strategy = strategy;
        Ok(options)
    }

    pub fn overwrite_schema_enabled(&self) -> bool {
        self.overwrite_schema.unwrap_or(false)
    }

    pub fn effective_compression(&self) -> DataSourceResult<DeltaCompressionCodec> {
        if let Some(codec) = self.compression {
            return Ok(codec);
        }
        match self.session_compression.as_deref() {
            Some(value) => DeltaCompressionCodec::parse(PARQUET_COMPRESSION_CODEC_CONFIG, value),
            None => Ok(DeltaCompressionCodec::default()),
        }
    }

    pub fn effective_max_records_per_file(&self) -> DataSourceResult<Option<NonZeroU64>> {
        let value = if let Some(limit) = self.max_records_per_file {
            Some(limit)
        } else if let Some(raw) = self.session_max_records_per_file.as_deref() {
            parse_explicit_i64(MAX_RECORDS_PER_FILE_CONFIG, raw)?
        } else {
            None
        };
        Ok(value
            .and_then(|v| u64::try_from(v).ok())
            .and_then(NonZeroU64::new))
    }
}

impl ResolveOptions for r#gen::DeltaWriteOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = r#gen::DeltaWritePartialOptions::initialize();
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        let mut options = partial.finalize()?;
        match (&options.txn_app_id, options.txn_version) {
            (Some(_), None) => return Err(DataSourceError::MissingOption { key: "txnVersion" }),
            (None, Some(_)) => return Err(DataSourceError::MissingOption { key: "txnAppId" }),
            _ => {}
        }
        // An explicit value, including an empty string, takes precedence.
        if options.user_metadata.is_none() {
            options.user_metadata = session_user_metadata(ctx.config())?;
        }
        // Capture raw session defaults on the driver without eagerly validating write-only
        // Parquet settings; non-writing operations (TRUNCATE, partition/DV-only DELETE,
        // mode("ignore") no-ops) must not fail on write-only session configs, while
        // Parquet-writing plans validate them when building `DeltaWriterExecOptions`.
        if let Some(service) = ctx.config().get_extension::<SessionConfigService>() {
            let mut defaults = service
                .get_options(&[
                    PARQUET_WRITER_VERSION,
                    STRING_PREFIX_LENGTH,
                    PARQUET_COMPRESSION_CODEC_CONFIG,
                    MAX_RECORDS_PER_FILE_CONFIG,
                ])?
                .into_iter();
            options.session_parquet_writer_version = defaults.next().flatten();
            options.session_string_prefix_length = defaults.next().flatten();
            options.session_compression = defaults.next().flatten();
            options.session_max_records_per_file = defaults.next().flatten();
        }
        Ok(options)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use datafusion::execution::{SessionState, SessionStateBuilder};
    use datafusion_common::{DataFusionError, Result};
    use sail_common_datafusion::session::config::SessionConfigProvider;

    use super::*;
    use crate::transaction::CommitProperties;

    #[derive(Default)]
    struct Provider {
        value: Mutex<Option<String>>,
        reads: AtomicUsize,
        fail: bool,
        key: Option<&'static str>,
    }

    impl SessionConfigProvider for Provider {
        fn get_options(&self, keys: &[&str]) -> Result<Vec<Option<String>>> {
            if keys
                == [
                    PARQUET_WRITER_VERSION,
                    STRING_PREFIX_LENGTH,
                    PARQUET_COMPRESSION_CODEC_CONFIG,
                    MAX_RECORDS_PER_FILE_CONFIG,
                ]
            {
                return Ok(vec![None, None, None, None]);
            }
            if keys == ALL_FILES_IN_CRC {
                return Ok(vec![None; keys.len()]);
            }
            assert_eq!(keys, &[self.key.unwrap_or(USER_METADATA_CONFIG)]);
            self.reads.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                return Err(DataFusionError::Plan("provider failed".to_string()));
            }
            Ok(vec![self.value.lock().unwrap().clone()])
        }

        fn get_options_with_prefix(
            &self,
            _prefix: &str,
        ) -> Result<std::collections::BTreeMap<String, String>> {
            Ok(Default::default())
        }
    }

    fn state(provider: Arc<Provider>) -> SessionState {
        SessionStateBuilder::new()
            .with_config(
                SessionConfig::new().with_extension(Arc::new(SessionConfigService::new(provider))),
            )
            .build()
    }

    fn metadata_option(key: &str, value: &str) -> OptionLayer {
        OptionLayer::OptionList {
            items: vec![(key.to_string(), value.to_string())],
        }
    }

    #[test]
    fn replace_where_check_defaults_and_errors() {
        assert!(session_replace_where_constraint_check(&SessionConfig::new()).unwrap());
        let provider = Arc::new(Provider {
            key: Some(REPLACE_WHERE_CHECK_CONFIG),
            ..Default::default()
        });
        let state = state(provider.clone());
        for (value, expected) in [
            (None, true),
            (Some("true"), true),
            (Some("FALSE"), false),
            (Some("false"), false),
            (Some("TRUE"), true),
        ] {
            *provider.value.lock().unwrap() = value.map(str::to_string);
            assert_eq!(
                session_replace_where_constraint_check(state.config()).unwrap(),
                expected
            );
        }
        for value in ["", "1", "yes"] {
            *provider.value.lock().unwrap() = Some(value.to_string());
            assert!(matches!(
                session_replace_where_constraint_check(state.config()),
                Err(DataFusionError::Plan(_))
            ));
        }
        let failing = state_with_failing_replace_where_provider();
        assert!(matches!(
            session_replace_where_constraint_check(failing.config()),
            Err(DataFusionError::Plan(message)) if message == "provider failed"
        ));
    }

    fn state_with_failing_replace_where_provider() -> SessionState {
        state(Arc::new(Provider {
            key: Some(REPLACE_WHERE_CHECK_CONFIG),
            fail: true,
            ..Default::default()
        }))
    }

    #[tokio::test]
    async fn replace_where_check_is_captured_in_the_incoming_plan() -> Result<()> {
        use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, col, lit};
        use sail_common_datafusion::datasource::{DataSource, SinkInfo, SinkMode};
        use sail_common_datafusion::logical_expr::ExprWithSource;

        use crate::lake_source::DeltaLakeSource;

        let provider = Arc::new(Provider {
            key: Some(REPLACE_WHERE_CHECK_CONFIG),
            ..Default::default()
        });
        let state = state(provider.clone());
        let input = LogicalPlanBuilder::empty(false)
            .project(vec![lit(1).alias("p")])?
            .build()?;
        let info = SinkInfo {
            input: input.clone(),
            identity_columns_to_track: vec![],
            delta_append_predicate: None,
            delta_retry_validation_error: None,
            sql_insert: false,
            metadata_only: false,
            mode: SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(col("p").eq(lit(1)), None)),
            },
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            cluster_by: None,
            options: vec![OptionLayer::OptionList {
                items: vec![
                    ("path".to_string(), "/unused".to_string()),
                    (REPLACE_WHERE_CHECK_CONFIG.to_string(), "false".to_string()),
                ],
            }],
            lakehouse_table: None,
            snapshot_pins: None,
            overwrite_static_partition: vec![],
            catalog_commit: None,
        };
        let checked = DeltaLakeSource.create_writer(&state, info.clone()).await?;
        *provider.value.lock().unwrap() = Some("false".to_string());
        let unchecked = DeltaLakeSource.create_writer(&state, info.clone()).await?;
        *provider.value.lock().unwrap() = Some("true".to_string());
        let check = |plan: &LogicalPlan| {
            let LogicalPlan::Extension(extension) = plan else {
                return Err(DataFusionError::Internal("expected Delta write".into()));
            };
            let write = extension
                .node
                .as_any()
                .downcast_ref::<crate::lake_source::DeltaWriteNode>()
                .unwrap();
            Ok(write.options().replace_where_check.clone())
        };
        assert_eq!(checked.inputs()[0], &input);
        assert_eq!(
            check(&checked)?.unwrap().column_refs(),
            col("p").column_refs()
        );
        assert_eq!(unchecked.inputs()[0], &input);
        assert!(check(&unchecked)?.is_none());
        assert_eq!(provider.reads.load(Ordering::SeqCst), 2);
        // A non-conditional write must not consult this setting.
        let append = SinkInfo {
            mode: SinkMode::Append,
            ..info.clone()
        };
        assert!(
            DeltaLakeSource
                .create_writer(&state_with_failing_replace_where_provider(), append)
                .await
                .is_ok()
        );
        assert!(
            DeltaLakeSource
                .create_writer(&state_with_failing_replace_where_provider(), info)
                .await
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn missing_provider_has_no_metadata_default() {
        let state = SessionStateBuilder::new().build();
        assert_eq!(
            r#gen::DeltaWriteOptions::resolve(&state, vec![])
                .unwrap()
                .user_metadata,
            None
        );
        assert_eq!(
            CommitProperties::from_session_config(state.config())
                .unwrap()
                .user_metadata,
            None
        );
        assert_eq!(
            r#gen::DeltaWriteOptions::resolve(&state, vec![metadata_option("userMetadata", "")])
                .unwrap()
                .user_metadata,
            Some("".to_string())
        );
    }

    #[test]
    fn session_metadata_is_captured_once_per_construction() {
        let provider = Arc::new(Provider::default());
        let state = state(provider.clone());
        let expected = [Some("first"), Some("second"), Some(""), None];
        let mut captured = Vec::new();
        for (index, value) in expected.iter().enumerate() {
            *provider.value.lock().unwrap() = value.map(str::to_string);
            let options = r#gen::DeltaWriteOptions::resolve(&state, vec![]).unwrap();
            let properties = CommitProperties::from_session_config(state.config()).unwrap();
            captured.push((options, properties));
            assert_eq!(provider.reads.load(Ordering::SeqCst), (index + 1) * 2);
        }
        for ((options, properties), expected) in captured.iter().zip(expected) {
            assert_eq!(options.user_metadata.as_deref(), expected);
            assert_eq!(properties.user_metadata.as_deref(), expected);
            assert_eq!(properties.clone().user_metadata.as_deref(), expected);
        }
        assert_eq!(provider.reads.load(Ordering::SeqCst), 8);
    }

    #[test]
    fn explicit_metadata_overrides_session_and_earlier_options() {
        let provider = Arc::new(Provider {
            value: Mutex::new(Some("session".to_string())),
            ..Default::default()
        });
        let state = state(provider.clone());
        // Delta TransactionHelper.getUserMetadata: an explicit Some("") also wins.
        for alias in ["userMetadata", "user_metadata"] {
            for value in ["per-write", ""] {
                let options = r#gen::DeltaWriteOptions::resolve(
                    &state,
                    vec![
                        metadata_option("userMetadata", "earlier"),
                        metadata_option(alias, value),
                    ],
                )
                .unwrap();
                assert_eq!(options.user_metadata.as_deref(), Some(value));
            }
        }
        assert_eq!(provider.reads.load(Ordering::SeqCst), 0);
        assert_eq!(provider.value.lock().unwrap().as_deref(), Some("session"));
    }

    #[test]
    fn metadata_provider_errors_propagate_when_a_default_is_needed() {
        let provider = Arc::new(Provider {
            fail: true,
            ..Default::default()
        });
        let state = state(provider.clone());
        assert!(r#gen::DeltaReadOptions::resolve(&state, vec![]).is_ok());
        assert!(
            r#gen::DeltaWriteOptions::resolve(&state, vec![metadata_option("userMetadata", "")])
                .is_ok()
        );
        assert_eq!(provider.reads.load(Ordering::SeqCst), 0);

        let error = r#gen::DeltaWriteOptions::resolve(&state, vec![]).unwrap_err();
        assert!(matches!(
            DataFusionError::from(error),
            DataFusionError::Plan(message) if message == "provider failed"
        ));
        assert!(matches!(
            CommitProperties::from_session_config(state.config()),
            Err(DataFusionError::Plan(message)) if message == "provider failed"
        ));
        assert_eq!(provider.reads.load(Ordering::SeqCst), 2);
    }

    #[derive(Default)]
    struct MapProvider(Mutex<std::collections::BTreeMap<String, String>>);

    impl SessionConfigProvider for MapProvider {
        fn get_options(&self, keys: &[&str]) -> Result<Vec<Option<String>>> {
            let map = self.0.lock().unwrap();
            Ok(keys.iter().map(|key| map.get(*key).cloned()).collect())
        }

        fn get_options_with_prefix(
            &self,
            prefix: &str,
        ) -> Result<std::collections::BTreeMap<String, String>> {
            let map = self.0.lock().unwrap();
            Ok(map
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }
    }

    fn state_with_map(entries: &[(&str, &str)]) -> SessionState {
        let map = entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        let provider = Arc::new(MapProvider(Mutex::new(map)));
        SessionStateBuilder::new()
            .with_config(
                SessionConfig::new().with_extension(Arc::new(SessionConfigService::new(provider))),
            )
            .build()
    }

    #[test]
    fn compression_and_max_records_precedence_and_validation() {
        use crate::physical_plan::DeltaWriterExecOptions;

        // Default session (no provider) -> snappy and unlimited.
        let empty_state = SessionStateBuilder::new().build();
        let defaults = r#gen::DeltaWriteOptions::resolve(&empty_state, vec![]).unwrap();
        assert_eq!(
            defaults.effective_compression().unwrap(),
            DeltaCompressionCodec::Snappy
        );
        assert_eq!(defaults.effective_max_records_per_file().unwrap(), None);

        // Read-side log replay helper sets strategy without touching session configs.
        let replay =
            r#gen::DeltaWriteOptions::with_log_replay_strategy(DeltaLogReplayStrategy::Hash)
                .unwrap();
        assert_eq!(
            replay.delta_log_replay_strategy,
            DeltaLogReplayStrategy::Hash
        );
        assert_eq!(replay.session_compression, None);
        assert_eq!(replay.session_max_records_per_file, None);

        // All valid codecs (case-insensitive) via write option.
        for (raw, expected) in [
            ("uncompressed", DeltaCompressionCodec::Uncompressed),
            ("none", DeltaCompressionCodec::Uncompressed),
            ("NONE", DeltaCompressionCodec::Uncompressed),
            ("snappy", DeltaCompressionCodec::Snappy),
            ("gzip", DeltaCompressionCodec::Gzip),
            ("brotli", DeltaCompressionCodec::Brotli),
            ("lz4", DeltaCompressionCodec::Lz4Raw),
            ("lz4_raw", DeltaCompressionCodec::Lz4Raw),
            ("ZSTD", DeltaCompressionCodec::Zstd),
        ] {
            let resolved = r#gen::DeltaWriteOptions::resolve(
                &empty_state,
                vec![metadata_option("COMPRESSION", raw)],
            )
            .unwrap();
            assert_eq!(resolved.effective_compression().unwrap(), expected, "{raw}");
        }

        // Invalid explicit compression write options are eagerly rejected in resolve().
        for invalid in ["", "???", "lzo", "lz4raw", "invalid", "zstd(3)"] {
            assert!(
                r#gen::DeltaWriteOptions::resolve(
                    &empty_state,
                    vec![metadata_option("compression", invalid)],
                )
                .is_err(),
                "{invalid:?}"
            );
        }

        // Session config fallback and write-option override precedence.
        let session_state = state_with_map(&[
            (PARQUET_COMPRESSION_CODEC_CONFIG, "zstd"),
            (MAX_RECORDS_PER_FILE_CONFIG, "5"),
        ]);
        let from_session = r#gen::DeltaWriteOptions::resolve(&session_state, vec![]).unwrap();
        assert_eq!(
            from_session.effective_compression().unwrap(),
            DeltaCompressionCodec::Zstd
        );
        assert_eq!(
            from_session.effective_max_records_per_file().unwrap(),
            NonZeroU64::new(5)
        );
        let writer_opts = DeltaWriterExecOptions::try_from(from_session).unwrap();
        assert_eq!(writer_opts.compression, DeltaCompressionCodec::Zstd);
        assert_eq!(writer_opts.max_records_per_file, NonZeroU64::new(5));

        // Write option overrides session config, including 0 and negative disabling the cap.
        let overridden = r#gen::DeltaWriteOptions::resolve(
            &session_state,
            vec![
                metadata_option("compression", "gzip"),
                metadata_option("maxRecordsPerFile", "0"),
            ],
        )
        .unwrap();
        assert_eq!(
            overridden.effective_compression().unwrap(),
            DeltaCompressionCodec::Gzip
        );
        assert_eq!(overridden.effective_max_records_per_file().unwrap(), None);

        for alias in [
            "maxRecordsPerFile",
            "MAXRECORDSPERFILE",
            "max_records_per_file",
        ] {
            let neg = r#gen::DeltaWriteOptions::resolve(
                &session_state,
                vec![metadata_option(alias, "-3")],
            )
            .unwrap();
            assert_eq!(neg.effective_max_records_per_file().unwrap(), None);

            let pos = r#gen::DeltaWriteOptions::resolve(
                &session_state,
                vec![metadata_option(alias, "2")],
            )
            .unwrap();
            assert_eq!(
                pos.effective_max_records_per_file().unwrap(),
                NonZeroU64::new(2)
            );
        }

        // TablePropertyList does not set compression or maxRecordsPerFile.
        let from_table_props = r#gen::DeltaWriteOptions::resolve(
            &empty_state,
            vec![OptionLayer::TablePropertyList {
                items: vec![
                    ("option.compression".to_string(), "zstd".to_string()),
                    ("compression".to_string(), "zstd".to_string()),
                    ("option.maxRecordsPerFile".to_string(), "3".to_string()),
                    ("maxRecordsPerFile".to_string(), "3".to_string()),
                ],
            }],
        )
        .unwrap();
        assert_eq!(
            from_table_props.effective_compression().unwrap(),
            DeltaCompressionCodec::Snappy
        );
        assert_eq!(
            from_table_props.effective_max_records_per_file().unwrap(),
            None
        );

        // Invalid explicit maxRecordsPerFile write options are eagerly rejected in resolve().
        for invalid in ["", "abc", "1.5"] {
            assert!(
                r#gen::DeltaWriteOptions::resolve(
                    &empty_state,
                    vec![metadata_option("maxRecordsPerFile", invalid)],
                )
                .is_err(),
                "{invalid:?}"
            );
        }

        // Unsupported/invalid session write configs are captured raw in resolve() so
        // non-writing paths succeed, and rejected when building DeltaWriterExecOptions.
        for bad_codec in ["lzo", "zstd(3)", "bogus"] {
            let bad_session_codec =
                state_with_map(&[(PARQUET_COMPRESSION_CODEC_CONFIG, bad_codec)]);
            let resolved = r#gen::DeltaWriteOptions::resolve(&bad_session_codec, vec![]).unwrap();
            assert_eq!(resolved.session_compression.as_deref(), Some(bad_codec));
            assert!(resolved.effective_compression().is_err(), "{bad_codec}");
            assert!(
                DeltaWriterExecOptions::try_from(resolved.clone()).is_err(),
                "{bad_codec}"
            );
            let meta_only = DeltaWriterExecOptions::for_metadata_only(resolved);
            assert_eq!(meta_only.compression, DeltaCompressionCodec::Snappy);

            // Explicit write option overrides unsupported/invalid session codec.
            let overridden = r#gen::DeltaWriteOptions::resolve(
                &bad_session_codec,
                vec![metadata_option("compression", "gzip")],
            )
            .unwrap();
            let writer_opts = DeltaWriterExecOptions::try_from(overridden).unwrap();
            assert_eq!(writer_opts.compression, DeltaCompressionCodec::Gzip);
        }

        let bad_session_limit = state_with_map(&[(MAX_RECORDS_PER_FILE_CONFIG, "not_a_number")]);
        let resolved_limit = r#gen::DeltaWriteOptions::resolve(&bad_session_limit, vec![]).unwrap();
        assert_eq!(
            resolved_limit.session_max_records_per_file.as_deref(),
            Some("not_a_number")
        );
        assert!(resolved_limit.effective_max_records_per_file().is_err());
        assert!(DeltaWriterExecOptions::try_from(resolved_limit.clone()).is_err());
        let meta_only = DeltaWriterExecOptions::for_metadata_only(resolved_limit);
        assert_eq!(meta_only.max_records_per_file, None);

        // Explicit maxRecordsPerFile overrides invalid session value (including 0 disabling cap).
        let overridden_limit = r#gen::DeltaWriteOptions::resolve(
            &bad_session_limit,
            vec![metadata_option("maxRecordsPerFile", "0")],
        )
        .unwrap();
        let writer_opts = DeltaWriterExecOptions::try_from(overridden_limit).unwrap();
        assert_eq!(writer_opts.max_records_per_file, None);
    }
}
