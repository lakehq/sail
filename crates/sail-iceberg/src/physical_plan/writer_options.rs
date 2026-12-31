// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};

use datafusion_common::{DataFusionError, Result};
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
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
pub const DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES: u64 = 64 * 1024 * 1024;
const SHRED_VARIANTS_OPTION_KEYS: &[&str] = &["shred-variants", "shred_variants", "shredVariants"];
const VARIANT_INFERENCE_BUFFER_SIZE_OPTION_KEYS: &[&str] = &[
    "variant-inference-buffer-size",
    "variant_inference_buffer_size",
    "variantInferenceBufferSize",
];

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
    pub copy_on_write_partitioning: bool,
    #[serde(default)]
    pub copy_on_write_single_partition: bool,
    pub target_file_size_bytes: Option<u64>,
    #[serde(default)]
    pub target_delete_file_size_bytes: Option<u64>,
    #[serde(default)]
    pub delete_granularity: Option<String>,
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
            copy_on_write_partitioning: true,
            copy_on_write_single_partition: false,
            target_file_size_bytes: None,
            target_delete_file_size_bytes: None,
            delete_granularity: None,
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
            copy_on_write_partitioning: true,
            copy_on_write_single_partition: false,
            target_file_size_bytes: options.target_file_size_bytes,
            target_delete_file_size_bytes: options.target_delete_file_size_bytes,
            delete_granularity: options.delete_granularity,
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

    pub fn validate_explicit_delete_options(&self) -> Result<()> {
        if let Some(value) = self.delete_granularity.as_deref() {
            PositionDeleteGranularity::parse(value)?;
        }
        if let Some(size) = self.target_delete_file_size_bytes {
            validate_target_delete_file_size(size)
                .map_err(|message| DataFusionError::Plan(message.to_string()))?;
        }
        Ok(())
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
        let compression = parquet_compression(codec, level)?;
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

fn parquet_compression(codec: &str, level: Option<&str>) -> Result<Compression> {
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
    Ok(compression)
}

pub(super) fn apply_column_properties(
    props: WriterProperties,
    properties: &HashMap<String, String>,
    schema: &crate::spec::Schema,
) -> Result<WriterProperties> {
    const MAX_BYTES: &str = "write.parquet.bloom-filter-max-bytes";
    const ENABLED: &str = "write.parquet.bloom-filter-enabled.column.";
    const STATS: &str = "write.parquet.stats-enabled.column.";
    let max_bytes = properties
        .get(MAX_BYTES)
        .map(|v| parse_usize_property(MAX_BYTES, v))
        .transpose()?
        .unwrap_or(1024 * 1024);
    if !(32..=i32::MAX as usize).contains(&max_bytes) {
        return datafusion_common::plan_err!(
            "Iceberg {MAX_BYTES} must be between 32 and {}",
            i32::MAX
        );
    }
    let arrow = crate::datasource::type_converter::iceberg_schema_to_arrow(schema)?;
    if !properties
        .keys()
        .any(|k| k.starts_with("write.parquet.") && k.contains(".column."))
        && !arrow
            .flattened_fields()
            .iter()
            .any(|f| f.data_type().is_floating())
    {
        return Ok(props);
    }
    let parquet = parquet::arrow::ArrowSchemaConverter::new()
        .with_coerce_types(props.coerce_types())
        .convert(&arrow)?;
    let mut builder = props.clone().into_builder();
    for column in parquet.columns() {
        // Field IDs connect Iceberg paths to Parquet list and map wrappers.
        let info = column.self_type().get_basic_info();
        if !info.has_id() {
            continue;
        }
        let Some(name) = schema.name_by_field_id(info.id()) else {
            continue;
        };
        let path = column.path();
        // Spark's dictionary and Bloom filters distinguish signed zeros, so
        // either can discard rows matching SQL equality even when explicitly enabled.
        let floating = matches!(
            column.physical_type(),
            parquet::basic::Type::FLOAT | parquet::basic::Type::DOUBLE
        );
        if floating {
            builder = builder.set_column_dictionary_enabled(path.clone(), false);
        } else if let Some(value) = properties.get(&format!(
            "write.parquet.dict-encoding-enabled.column.{name}"
        )) {
            builder = builder
                .set_column_dictionary_enabled(path.clone(), value.eq_ignore_ascii_case("true"));
        }
        let codec = properties.get(&format!("write.parquet.compression-codec.column.{name}"));
        let level = properties.get(&format!("write.parquet.compression-level.column.{name}"));
        if let Some(level) = level
            && level.parse::<i32>().is_err()
        {
            return datafusion_common::plan_err!(
                "Invalid Iceberg compression level for column {name}: {level}"
            );
        }
        if codec.is_some() || level.is_some() {
            let compression = match codec {
                Some(codec) => parquet_compression(codec, level.map(String::as_str))?,
                None => match props.compression(path) {
                    Compression::GZIP(_) => parquet_compression("gzip", level.map(String::as_str))?,
                    Compression::ZSTD(_) => parquet_compression("zstd", level.map(String::as_str))?,
                    other => other,
                },
            };
            builder = builder.set_column_compression(path.clone(), compression);
        }
        if let Some(value) = properties.get(&format!("{STATS}{name}")) {
            let stats = if value.eq_ignore_ascii_case("true") {
                EnabledStatistics::Page
            } else {
                EnabledStatistics::None
            };
            builder = builder.set_column_statistics_enabled(path.clone(), stats);
        }
        if floating
            || !properties
                .get(&format!("{ENABLED}{name}"))
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        {
            continue;
        }
        let (fpp, ndv) = bloom_filter_size(properties, name, max_bytes)?;
        builder = builder
            .set_column_bloom_filter_fpp(path.clone(), fpp)
            .set_column_bloom_filter_max_ndv(path.clone(), ndv);
    }
    Ok(builder.build())
}

fn bloom_filter_size(
    properties: &HashMap<String, String>,
    name: &str,
    max_bytes: usize,
) -> Result<(f64, u64)> {
    let fpp_key = format!("write.parquet.bloom-filter-fpp.column.{name}");
    let ndv_key = format!("write.parquet.bloom-filter-ndv.column.{name}");
    let fpp = match properties.get(&fpp_key) {
        None => 0.01,
        Some(v) => v
            .parse::<f64>()
            .ok()
            .filter(|p| *p > 0.0 && *p < 1.0)
            .ok_or_else(|| {
                datafusion_common::plan_datafusion_err!("Invalid Iceberg {fpp_key}: {v}")
            })?,
    };
    let ndv = match properties.get(&ndv_key) {
        None => u64::MAX,
        Some(v) => v
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0 && *n <= i64::MAX as u64)
            .ok_or_else(|| {
                datafusion_common::plan_datafusion_err!("Invalid Iceberg {ndv_key}: {v}")
            })?,
    };
    // Arrow sizes an eight-hash split-block filter from NDV and FPP, then rounds
    // up to a power of two. Invert that sizing rule at the largest allowed block.
    let capacity = 1usize << max_bytes.ilog2();
    let per_byte = -(1.0 - fpp.powf(0.125)).ln();
    let limit = (capacity as f64 * per_byte) as u64;
    if limit == 0 {
        return datafusion_common::plan_err!(
            "Iceberg {fpp_key} cannot fit in write.parquet.bloom-filter-max-bytes={max_bytes}"
        );
    }
    Ok((fpp, ndv.min(limit)))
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

    #[test]
    fn floating_column_settings_cannot_enable_signed_zero_pruning() -> Result<()> {
        use crate::spec::{NestedField, PrimitiveType, Type};

        for ty in [PrimitiveType::Float, PrimitiveType::Double] {
            let schema = crate::spec::Schema::builder()
                .with_fields([Arc::new(NestedField::optional(1, "v", Type::Primitive(ty)))])
                .build()
                .map_err(DataFusionError::Plan)?;
            let properties = HashMap::from([
                (
                    "write.parquet.bloom-filter-enabled.column.v".into(),
                    "true".into(),
                ),
                (
                    "write.parquet.dict-encoding-enabled.column.v".into(),
                    "true".into(),
                ),
            ]);
            let props = apply_column_properties(WriterProperties::default(), &properties, &schema)?;
            let path = "v".into();
            assert!(!props.dictionary_enabled(&path));
            assert!(props.bloom_filter_properties(&path).is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn column_settings_control_persisted_parquet_filters_and_statistics() -> Result<()> {
        use parquet::bloom_filter::Sbbf;

        use crate::spec::{NestedField, PrimitiveType, Type};
        let iceberg = crate::spec::Schema::builder()
            .with_fields(["key", "payload"].into_iter().enumerate().map(|(i, name)| {
                Arc::new(NestedField::optional(
                    i as i32 + 1,
                    name,
                    Type::Primitive(PrimitiveType::Int),
                ))
            }))
            .build()
            .map_err(DataFusionError::Plan)?;
        let schema = Arc::new(crate::datasource::type_converter::iceberg_schema_to_arrow(
            &iceberg,
        )?);
        let mut properties = HashMap::from([
            (
                "write.parquet.bloom-filter-enabled.column.key".into(),
                "true".into(),
            ),
            (
                "write.parquet.bloom-filter-ndv.column.key".into(),
                "100000".into(),
            ),
            (
                "write.parquet.bloom-filter-fpp.column.key".into(),
                "0.001".into(),
            ),
            ("write.parquet.bloom-filter-max-bytes".into(), "100".into()),
            (
                "write.parquet.bloom-filter-ndv.column.payload".into(),
                "2".into(),
            ),
            (
                "write.parquet.stats-enabled.column.payload".into(),
                "false".into(),
            ),
        ]);
        let props = apply_column_properties(WriterProperties::default(), &properties, &iceberg)?;
        let filter = props
            .bloom_filter_properties(&"key".into())
            .expect("key filter");
        assert_eq!(filter.fpp(), 0.001);
        let mut writer = ArrowParquetWriter::try_new(&schema, props, Vec::new())
            .map_err(DataFusionError::Execution)?;
        let values = Arc::new(Int32Array::from_iter_values(0..100));
        writer
            .write_batch(&RecordBatch::try_new(schema, vec![values.clone(), values])?)
            .await
            .map_err(DataFusionError::Execution)?;
        let (bytes, meta) = writer.close().await.map_err(DataFusionError::Execution)?;
        let bytes = bytes::Bytes::from(bytes);
        let group = meta.parquet_metadata.row_group(0);
        let filter =
            Sbbf::read_from_column_chunk(group.column(0), &bytes)?.expect("persisted filter");
        assert_eq!(filter.num_blocks(), 2);
        assert!((0i32..100).all(|v| filter.check(&v)));
        assert!(group.column(0).statistics().is_some());
        assert!(group.column(1).statistics().is_none());
        assert!(Sbbf::read_from_column_chunk(group.column(1), &bytes)?.is_none());
        for (key, value) in [("fpp", "0"), ("fpp", "NaN"), ("fpp", "1"), ("ndv", "0")] {
            let key = format!("write.parquet.bloom-filter-{key}.column.key");
            let prev = properties
                .insert(key.clone(), value.into())
                .expect("property");
            assert!(
                apply_column_properties(WriterProperties::default(), &properties, &iceberg)
                    .is_err()
            );
            properties.insert(key, prev);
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
        assert!(bad_opts.validate_explicit_delete_options().is_err());
        for size in [0, i64::MAX as u64 + 1, u64::MAX] {
            let invalid = IcebergWriterExecOptions {
                target_delete_file_size_bytes: Some(size),
                ..Default::default()
            };
            assert!(invalid.validate_explicit_delete_options().is_err());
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
}
