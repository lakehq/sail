// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};

use datafusion_common::{DataFusionError, Result};
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::WriterProperties;
use sail_common::utils::parquet::SAIL_PARQUET_CREATED_BY;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::variant::DEFAULT_VARIANT_INFERENCE_NODE_BUDGET;
use serde::{Deserialize, Serialize};

use crate::operations::write::config::VariantShreddingConfig;
use crate::options::r#gen::IcebergWriteOptions;
use crate::options::validate_target_delete_file_size;

const PARQUET_SHRED_VARIANTS: &str = "write.parquet.shred-variants";
const PARQUET_VARIANT_INFERENCE_BUFFER_SIZE: &str = "write.parquet.variant-inference-buffer-size";
const DELETE_GRANULARITY_PROPERTY: &str = "write.delete.granularity";
const DELETE_TARGET_FILE_SIZE_PROPERTY: &str = "write.delete.target-file-size-bytes";
const WRITE_DISTRIBUTION_MODE_PROPERTY: &str = "write.distribution-mode";
const WRITE_SPARK_FANOUT_ENABLED_PROPERTY: &str = "write.spark.fanout.enabled";
pub const DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES: u64 = 64 * 1024 * 1024;
const SHRED_VARIANTS_OPTION_KEYS: &[&str] = &["shred-variants", "shred_variants", "shredVariants"];
const VARIANT_INFERENCE_BUFFER_SIZE_OPTION_KEYS: &[&str] = &[
    "variant-inference-buffer-size",
    "variant_inference_buffer_size",
    "variantInferenceBufferSize",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteDistributionMode {
    None,
    Hash,
    Range,
}

impl WriteDistributionMode {
    pub fn parse(value: &str) -> Result<Self> {
        if value.eq_ignore_ascii_case("none") {
            Ok(Self::None)
        } else if value.eq_ignore_ascii_case("hash") {
            Ok(Self::Hash)
        } else if value.eq_ignore_ascii_case("range") {
            Ok(Self::Range)
        } else {
            datafusion_common::plan_err!("Unknown Iceberg write distribution mode: {value}")
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PositionDeleteGranularity {
    File,
    Partition,
}

impl PositionDeleteGranularity {
    pub fn parse(value: &str) -> Result<Self> {
        if value.eq_ignore_ascii_case("file") {
            Ok(Self::File)
        } else if value.eq_ignore_ascii_case("partition") {
            Ok(Self::Partition)
        } else {
            datafusion_common::plan_err!("Unknown delete granularity: {value}")
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct VariantShreddingOptionPresence {
    shred_variants: bool,
    variant_inference_buffer_size: bool,
}

/// Options for the Iceberg writer execution plan.
/// This is a subset of `IcebergWriteOptions` containing only the fields used
/// during physical writing. It derives serde for use in the physical plan.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergWriterExecOptions {
    pub target_file_size_bytes: Option<u64>,
    #[serde(default)]
    pub target_delete_file_size_bytes: Option<u64>,
    #[serde(default)]
    pub delete_granularity: Option<String>,
    #[serde(default)]
    pub distribution_mode: Option<String>,
    #[serde(default)]
    pub fanout_enabled: Option<bool>,
    #[serde(default)]
    pub max_open_files_per_task: Option<usize>,
    #[serde(default)]
    pub preserve_input_partitions: bool,
    pub compression_codec: Option<String>,
    pub compression_level: Option<String>,
    pub merge_schema: bool,
    pub overwrite_schema: bool,
    pub write_data_path: Option<String>,
    pub write_folder_storage_path: Option<String>,
    pub table_properties: Vec<(String, String)>,
    #[serde(default)]
    pub snapshot_properties: BTreeMap<String, String>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    pub shred_variants: bool,
    pub shred_variants_explicit: bool,
    pub variant_inference_buffer_size: usize,
    pub variant_inference_buffer_size_explicit: bool,
    pub target_file_size: u64,
}

impl Default for IcebergWriterExecOptions {
    fn default() -> Self {
        Self {
            target_file_size_bytes: None,
            target_delete_file_size_bytes: None,
            delete_granularity: None,
            distribution_mode: None,
            fanout_enabled: None,
            max_open_files_per_task: None,
            preserve_input_partitions: false,
            compression_codec: None,
            compression_level: None,
            merge_schema: false,
            overwrite_schema: false,
            write_data_path: None,
            write_folder_storage_path: None,
            table_properties: vec![],
            snapshot_properties: BTreeMap::new(),
            lakehouse_table: None,
            shred_variants: false,
            shred_variants_explicit: false,
            variant_inference_buffer_size: 100,
            variant_inference_buffer_size_explicit: false,
            target_file_size: 134_217_728,
        }
    }
}

impl From<IcebergWriteOptions> for IcebergWriterExecOptions {
    fn from(options: IcebergWriteOptions) -> Self {
        Self {
            target_file_size_bytes: options.target_file_size_bytes,
            target_delete_file_size_bytes: options.target_delete_file_size_bytes,
            delete_granularity: options.delete_granularity,
            distribution_mode: options.distribution_mode,
            fanout_enabled: options.fanout_enabled,
            max_open_files_per_task: None,
            preserve_input_partitions: false,
            compression_codec: options.compression_codec,
            compression_level: options.compression_level,
            merge_schema: options.merge_schema,
            overwrite_schema: options.overwrite_schema,
            write_data_path: options.write_data_path,
            write_folder_storage_path: options.write_folder_storage_path,
            table_properties: vec![],
            snapshot_properties: options.snapshot_properties,
            lakehouse_table: None,
            shred_variants: options.shred_variants,
            shred_variants_explicit: false,
            variant_inference_buffer_size: options.variant_inference_buffer_size,
            variant_inference_buffer_size_explicit: false,
            target_file_size: 134_217_728,
        }
    }
}

impl IcebergWriterExecOptions {
    pub fn target_file_size(&self, properties: &HashMap<String, String>) -> Result<u64> {
        let size = self.target_file_size_bytes.map(Ok).unwrap_or_else(|| {
            properties
                .get("write.target-file-size-bytes")
                .map(|value| {
                    value.parse::<u64>().map_err(|_| {
                        DataFusionError::Plan(format!(
                            "Invalid Iceberg write.target-file-size-bytes: {value}"
                        ))
                    })
                })
                .unwrap_or(Ok(512 * 1024 * 1024))
        })?;
        if size == 0 {
            return datafusion_common::plan_err!("Iceberg target file size must be positive");
        }
        Ok(size)
    }

    pub fn validate_explicit_options(&self) -> Result<()> {
        if let Some(value) = self.delete_granularity.as_deref() {
            PositionDeleteGranularity::parse(value)?;
        }
        if let Some(value) = self.distribution_mode.as_deref() {
            WriteDistributionMode::parse(value)?;
        }
        if let Some(size) = self.target_delete_file_size_bytes {
            validate_target_delete_file_size(size)
                .map_err(|message| DataFusionError::Plan(message.to_string()))?;
        }
        Ok(())
    }

    /// Resolve effective write distribution mode:
    /// write option (`distribution-mode`) > table property (`write.distribution-mode`) >
    /// default (`range` if sorted, `hash` if partitioned, else `none`).
    pub fn write_distribution_mode(
        &self,
        properties: &HashMap<String, String>,
        is_partitioned: bool,
        is_sorted: bool,
    ) -> Result<WriteDistributionMode> {
        let mode = match self.distribution_mode.as_deref().or_else(|| {
            properties
                .get(WRITE_DISTRIBUTION_MODE_PROPERTY)
                .map(String::as_str)
        }) {
            Some(value) => WriteDistributionMode::parse(value)?,
            None if is_sorted => WriteDistributionMode::Range,
            None if is_partitioned => WriteDistributionMode::Hash,
            None => WriteDistributionMode::None,
        };
        Ok(match mode {
            WriteDistributionMode::Range if !is_partitioned && !is_sorted => {
                WriteDistributionMode::None
            }
            WriteDistributionMode::Hash if !is_partitioned => WriteDistributionMode::None,
            other => other,
        })
    }

    /// Unsorted tables can write separate partitions concurrently without a local sort.
    pub fn fanout_enabled(
        &self,
        properties: &HashMap<String, String>,
        is_sorted: bool,
    ) -> Result<bool> {
        if let Some(explicit) = self.fanout_enabled {
            return Ok(explicit);
        }
        if let Some(value) = properties.get(WRITE_SPARK_FANOUT_ENABLED_PROPERTY) {
            return parse_bool_property(WRITE_SPARK_FANOUT_ENABLED_PROPERTY, value);
        }
        Ok(!is_sorted)
    }

    /// Resolve effective delete granularity:
    /// write option (`delete-granularity`) > table property (`write.delete.granularity`) > default (`partition`).
    pub fn delete_granularity(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<PositionDeleteGranularity> {
        let value = self.delete_granularity.as_deref().or_else(|| {
            properties
                .get(DELETE_GRANULARITY_PROPERTY)
                .map(String::as_str)
        });
        match value {
            Some(value) => PositionDeleteGranularity::parse(value),
            None => Ok(PositionDeleteGranularity::Partition),
        }
    }

    /// Resolve effective target delete file size in bytes:
    /// write option (`target-delete-file-size-bytes`) > table property (`write.delete.target-file-size-bytes`) > default (64 MiB).
    pub fn target_delete_file_size(&self, properties: &HashMap<String, String>) -> Result<u64> {
        let size = self
            .target_delete_file_size_bytes
            .map(Ok)
            .unwrap_or_else(|| {
                properties
                    .get(DELETE_TARGET_FILE_SIZE_PROPERTY)
                    .map(|value| {
                        value.parse::<u64>().map_err(|_| {
                            DataFusionError::Plan(format!(
                                "Invalid Iceberg {DELETE_TARGET_FILE_SIZE_PROPERTY}: {value}"
                            ))
                        })
                    })
                    .unwrap_or(Ok(DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES))
            })?;
        validate_target_delete_file_size(size).map_err(|message| {
            DataFusionError::Plan(format!(
                "Invalid Iceberg {DELETE_TARGET_FILE_SIZE_PROPERTY}: {size} ({message})"
            ))
        })
    }

    pub fn parquet_properties(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<WriterProperties> {
        let codec = self
            .compression_codec
            .as_deref()
            .or_else(|| {
                properties
                    .get("write.parquet.compression-codec")
                    .map(String::as_str)
            })
            .unwrap_or("zstd");
        let level = self.compression_level.as_deref().or_else(|| {
            properties
                .get("write.parquet.compression-level")
                .map(String::as_str)
        });
        let invalid = |error: String| {
            DataFusionError::Plan(format!(
                "Invalid Iceberg Parquet compression {codec}: {error}"
            ))
        };
        let compression = match codec.to_ascii_lowercase().as_str() {
            "uncompressed" | "none" => Compression::UNCOMPRESSED,
            "snappy" => Compression::SNAPPY,
            "lz4" | "lz4_raw" => Compression::LZ4_RAW,
            "zstd" => Compression::ZSTD(match level {
                Some(level) => ZstdLevel::try_new(
                    level
                        .parse()
                        .map_err(|error: std::num::ParseIntError| invalid(error.to_string()))?,
                )
                .map_err(|error| invalid(error.to_string()))?,
                None => ZstdLevel::default(),
            }),
            "gzip" => Compression::GZIP(match level {
                Some(level) => GzipLevel::try_new(
                    level
                        .parse()
                        .map_err(|error: std::num::ParseIntError| invalid(error.to_string()))?,
                )
                .map_err(|error| invalid(error.to_string()))?,
                None => GzipLevel::default(),
            }),
            _ => {
                return datafusion_common::plan_err!(
                    "Unsupported Iceberg Parquet compression codec: {codec}"
                );
            }
        };
        let positive = |key: &str, default: usize| -> Result<usize> {
            let value = properties
                .get(key)
                .map(|value| parse_usize_property(key, value))
                .transpose()?
                .unwrap_or(default);
            if value == 0 {
                return datafusion_common::plan_err!("Iceberg {key} must be positive");
            }
            Ok(value)
        };
        Ok(WriterProperties::builder()
            .set_compression(compression)
            .set_created_by(SAIL_PARQUET_CREATED_BY.to_string())
            .set_statistics_truncate_length(None)
            // Iceberg sizes Parquet row groups solely by `write.parquet.row-group-size-bytes`;
            // clear arrow-rs's default 1,048,576-row cap so narrow tables are not split early.
            .set_max_row_group_row_count(None)
            .set_max_row_group_bytes(Some(positive(
                "write.parquet.row-group-size-bytes",
                128 * 1024 * 1024,
            )?))
            .set_data_page_size_limit(positive("write.parquet.page-size-bytes", 1024 * 1024)?)
            .set_data_page_row_count_limit(positive("write.parquet.page-row-limit", 20_000)?)
            .set_dictionary_page_size_limit(positive(
                "write.parquet.dict-size-bytes",
                2 * 1024 * 1024,
            )?)
            .build())
    }

    pub fn variant_shredding_option_presence(
        layers: &[OptionLayer],
    ) -> VariantShreddingOptionPresence {
        let mut presence = VariantShreddingOptionPresence::default();
        for layer in layers {
            match layer {
                OptionLayer::OptionList { items } => {
                    for (key, _) in items {
                        if SHRED_VARIANTS_OPTION_KEYS
                            .iter()
                            .any(|candidate| key.eq_ignore_ascii_case(candidate))
                        {
                            presence.shred_variants = true;
                        }
                        if VARIANT_INFERENCE_BUFFER_SIZE_OPTION_KEYS
                            .iter()
                            .any(|candidate| key.eq_ignore_ascii_case(candidate))
                        {
                            presence.variant_inference_buffer_size = true;
                        }
                    }
                }
                OptionLayer::TablePropertyList { items } => {
                    for (key, _) in items {
                        if key == PARQUET_SHRED_VARIANTS {
                            presence.shred_variants = true;
                        }
                        if key == PARQUET_VARIANT_INFERENCE_BUFFER_SIZE {
                            presence.variant_inference_buffer_size = true;
                        }
                    }
                }
                OptionLayer::TableLocation { .. }
                | OptionLayer::AsOfTimestamp { .. }
                | OptionLayer::AsOfIntegerVersion { .. }
                | OptionLayer::AsOfStringVersion { .. } => {}
            }
        }
        presence
    }

    pub fn apply_variant_shredding_option_presence(
        &mut self,
        presence: VariantShreddingOptionPresence,
    ) {
        self.shred_variants_explicit = presence.shred_variants;
        self.variant_inference_buffer_size_explicit = presence.variant_inference_buffer_size;
    }

    pub fn variant_shredding_config(
        &self,
        table_properties: &HashMap<String, String>,
    ) -> Result<VariantShreddingConfig> {
        let enabled = if self.shred_variants_explicit {
            self.shred_variants
        } else {
            table_properties
                .get(PARQUET_SHRED_VARIANTS)
                .map(|value| parse_bool_property(PARQUET_SHRED_VARIANTS, value))
                .transpose()?
                .unwrap_or(self.shred_variants)
        };

        let inference_buffer_size = if self.variant_inference_buffer_size_explicit {
            self.variant_inference_buffer_size
        } else {
            table_properties
                .get(PARQUET_VARIANT_INFERENCE_BUFFER_SIZE)
                .map(|value| parse_usize_property(PARQUET_VARIANT_INFERENCE_BUFFER_SIZE, value))
                .transpose()?
                .unwrap_or(self.variant_inference_buffer_size)
        };

        Ok(VariantShreddingConfig {
            enabled,
            inference_buffer_size,
            inference_node_budget: DEFAULT_VARIANT_INFERENCE_NODE_BUDGET,
        })
    }
}

fn parse_bool_property(key: &str, value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(DataFusionError::Plan(format!(
            "invalid Iceberg table property {key} value: {value}"
        ))),
    }
}

fn parse_usize_property(key: &str, value: &str) -> Result<usize> {
    value.parse::<usize>().map_err(|_| {
        DataFusionError::Plan(format!(
            "invalid Iceberg table property {key} value: {value}"
        ))
    })
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;
    use crate::operations::write::arrow_parquet::ArrowParquetWriter;

    #[test]
    fn snapshot_properties_json_defaults_and_roundtrips() {
        let options = IcebergWriterExecOptions {
            snapshot_properties: BTreeMap::from([
                ("run.id".into(), "CaseValue".into()),
                ("empty".into(), "".into()),
            ]),
            ..Default::default()
        };
        let mut value = serde_json::to_value(&options).expect("writer options JSON");
        let decoded: IcebergWriterExecOptions =
            serde_json::from_value(value.clone()).expect("roundtrip");
        assert_eq!(decoded.snapshot_properties, options.snapshot_properties);
        value
            .as_object_mut()
            .expect("JSON object")
            .remove("snapshot_properties");
        let decoded: IcebergWriterExecOptions =
            serde_json::from_value(value).expect("older options");
        assert!(decoded.snapshot_properties.is_empty());
    }

    #[test]
    fn parquet_properties_clears_row_group_row_count_cap_and_honors_bytes() -> Result<()> {
        let options = IcebergWriterExecOptions::default();

        let default_props = options.parquet_properties(&HashMap::new())?;
        assert_eq!(default_props.max_row_group_row_count(), None);
        assert_eq!(default_props.max_row_group_bytes(), Some(128 * 1024 * 1024));

        let custom_props = options.parquet_properties(&HashMap::from([(
            "write.parquet.row-group-size-bytes".to_string(),
            (256 * 1024 * 1024usize).to_string(),
        )]))?;
        assert_eq!(custom_props.max_row_group_row_count(), None);
        assert_eq!(custom_props.max_row_group_bytes(), Some(256 * 1024 * 1024));

        for invalid in ["0", "not-a-number"] {
            let err = options.parquet_properties(&HashMap::from([(
                "write.parquet.row-group-size-bytes".to_string(),
                invalid.to_string(),
            )]));
            assert!(err.is_err(), "expected error for {invalid}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn parquet_writer_writes_over_one_million_narrow_rows_by_byte_limit() -> Result<()> {
        const TOTAL_ROWS: usize = 1_100_000;
        const CHUNK_ROWS: usize = 100_000;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let write_all = |props: WriterProperties| {
            let schema = Arc::clone(&schema);
            async move {
                let mut writer = ArrowParquetWriter::try_new(schema.as_ref(), props, Vec::new())
                    .map_err(DataFusionError::Execution)?;
                for start in (0..TOTAL_ROWS).step_by(CHUNK_ROWS) {
                    let end = (start + CHUNK_ROWS).min(TOTAL_ROWS);
                    let values = Int32Array::from_iter_values(start as i32..end as i32);
                    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])?;
                    writer
                        .write_batch(&batch)
                        .await
                        .map_err(DataFusionError::Execution)?;
                }
                let (_, meta) = writer.close().await.map_err(DataFusionError::Execution)?;
                Ok::<_, DataFusionError>(meta)
            }
        };

        let options = IcebergWriterExecOptions::default();

        // With the default 128 MiB row-group byte limit, 1.1M narrow rows fit in a single row group
        // instead of being split at arrow-rs's 1,048,576-row default cap.
        let default_props = options.parquet_properties(&HashMap::new())?;
        let single_rg_meta = write_all(default_props).await?;
        assert_eq!(single_rg_meta.num_rows, TOTAL_ROWS as u64);
        assert_eq!(single_rg_meta.parquet_metadata.num_row_groups(), 1);
        assert_eq!(
            single_rg_meta.parquet_metadata.row_group(0).num_rows(),
            TOTAL_ROWS as i64
        );

        // With a smaller byte limit, row groups still split once the byte threshold is reached.
        let small_rg_props = options.parquet_properties(&HashMap::from([(
            "write.parquet.row-group-size-bytes".to_string(),
            (512 * 1024usize).to_string(),
        )]))?;
        let multi_rg_meta = write_all(small_rg_props).await?;
        assert_eq!(multi_rg_meta.num_rows, TOTAL_ROWS as u64);
        assert!(multi_rg_meta.parquet_metadata.num_row_groups() > 1);
        let row_group_counts: Vec<i64> = multi_rg_meta
            .parquet_metadata
            .row_groups()
            .iter()
            .map(|rg| rg.num_rows())
            .collect();
        assert_eq!(row_group_counts.iter().sum::<i64>(), TOTAL_ROWS as i64);
        assert!(row_group_counts.iter().all(|&rows| rows < 1_048_576));

        Ok(())
    }

    #[test]
    fn delete_layout_options_enforce_precedence_validation_and_json_roundtrip() -> Result<()> {
        let default_opts = IcebergWriterExecOptions::default();
        let empty = HashMap::new();
        assert_eq!(
            default_opts.delete_granularity(&empty)?,
            PositionDeleteGranularity::Partition
        );
        assert_eq!(
            default_opts.target_delete_file_size(&empty)?,
            DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES
        );

        // Table properties override defaults.
        let props = HashMap::from([
            ("write.delete.granularity".to_string(), "FILE".to_string()),
            (
                "write.delete.target-file-size-bytes".to_string(),
                "8192".to_string(),
            ),
        ]);
        assert_eq!(
            default_opts.delete_granularity(&props)?,
            PositionDeleteGranularity::File
        );
        assert_eq!(default_opts.target_delete_file_size(&props)?, 8192);

        // Write options override table properties (including invalid table properties).
        let override_opts = IcebergWriterExecOptions {
            delete_granularity: Some("partition".to_string()),
            target_delete_file_size_bytes: Some(2048),
            ..Default::default()
        };
        let invalid_props = HashMap::from([
            (
                "write.delete.granularity".to_string(),
                "invalid".to_string(),
            ),
            (
                "write.delete.target-file-size-bytes".to_string(),
                "0".to_string(),
            ),
        ]);
        assert_eq!(
            override_opts.delete_granularity(&invalid_props)?,
            PositionDeleteGranularity::Partition
        );
        assert_eq!(override_opts.target_delete_file_size(&invalid_props)?, 2048);

        // Invalid table properties fail when not overridden.
        assert!(default_opts.delete_granularity(&invalid_props).is_err());
        assert!(
            default_opts
                .target_delete_file_size(&invalid_props)
                .is_err()
        );
        assert!(
            default_opts
                .target_delete_file_size(&HashMap::from([(
                    "write.delete.target-file-size-bytes".to_string(),
                    "not-a-number".to_string(),
                )]))
                .is_err()
        );

        // Invalid explicit write options fail validation.
        let bad_opts = IcebergWriterExecOptions {
            delete_granularity: Some("bogus".to_string()),
            ..Default::default()
        };
        assert!(bad_opts.validate_explicit_options().is_err());
        for size in [0, i64::MAX as u64 + 1, u64::MAX] {
            let invalid = IcebergWriterExecOptions {
                target_delete_file_size_bytes: Some(size),
                ..Default::default()
            };
            assert!(invalid.validate_explicit_options().is_err());
        }

        // JSON roundtrip and backwards-compatible defaults.
        let mut value = serde_json::to_value(&override_opts).expect("writer options JSON");
        let decoded: IcebergWriterExecOptions =
            serde_json::from_value(value.clone()).expect("roundtrip");
        assert_eq!(decoded.delete_granularity.as_deref(), Some("partition"));
        assert_eq!(decoded.target_delete_file_size_bytes, Some(2048));
        value
            .as_object_mut()
            .expect("JSON object")
            .remove("delete_granularity");
        value
            .as_object_mut()
            .expect("JSON object")
            .remove("target_delete_file_size_bytes");
        let legacy: IcebergWriterExecOptions = serde_json::from_value(value).expect("legacy JSON");
        assert_eq!(legacy.delete_granularity, None);
        assert_eq!(legacy.target_delete_file_size_bytes, None);

        Ok(())
    }

    #[test]
    fn write_distribution_and_fanout_options_resolve_precedence_and_defaults() -> Result<()> {
        let default_opts = IcebergWriterExecOptions::default();
        let empty = HashMap::new();

        // Defaults: range if sorted, hash if partitioned, none otherwise.
        assert_eq!(
            default_opts.write_distribution_mode(&empty, false, false)?,
            WriteDistributionMode::None
        );
        assert_eq!(
            default_opts.write_distribution_mode(&empty, true, false)?,
            WriteDistributionMode::Hash
        );
        assert_eq!(
            default_opts.write_distribution_mode(&empty, false, true)?,
            WriteDistributionMode::Range
        );
        assert_eq!(
            default_opts.write_distribution_mode(&empty, true, true)?,
            WriteDistributionMode::Range
        );
        assert!(default_opts.fanout_enabled(&empty, false)?);
        assert!(!default_opts.fanout_enabled(&empty, true)?);

        // Table properties override defaults, and adjustment downgrades hash/range on unpartitioned unsorted tables.
        let props = HashMap::from([
            ("write.distribution-mode".to_string(), "none".to_string()),
            ("write.spark.fanout.enabled".to_string(), "true".to_string()),
        ]);
        assert_eq!(
            default_opts.write_distribution_mode(&props, true, false)?,
            WriteDistributionMode::None
        );
        assert!(default_opts.fanout_enabled(&props, true)?);
        assert_eq!(
            default_opts.write_distribution_mode(
                &HashMap::from([("write.distribution-mode".to_string(), "hash".to_string())]),
                false,
                false,
            )?,
            WriteDistributionMode::None
        );

        // Explicit write options override table properties (even invalid ones).
        let override_opts = IcebergWriterExecOptions {
            distribution_mode: Some("range".to_string()),
            fanout_enabled: Some(false),
            ..Default::default()
        };
        let invalid_props = HashMap::from([
            ("write.distribution-mode".to_string(), "bogus".to_string()),
            (
                "write.spark.fanout.enabled".to_string(),
                "not-a-bool".to_string(),
            ),
        ]);
        assert_eq!(
            override_opts.write_distribution_mode(&invalid_props, true, false)?,
            WriteDistributionMode::Range
        );
        assert!(!override_opts.fanout_enabled(&invalid_props, false)?);

        // Invalid properties and options fail.
        assert!(
            default_opts
                .write_distribution_mode(&invalid_props, true, false)
                .is_err()
        );
        assert!(default_opts.fanout_enabled(&invalid_props, true).is_err());
        assert!(
            IcebergWriterExecOptions {
                distribution_mode: Some("bogus".to_string()),
                ..Default::default()
            }
            .validate_explicit_options()
            .is_err()
        );

        Ok(())
    }
}
