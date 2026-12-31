// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::num::NonZeroU64;

use datafusion_common::{DataFusionError, Result, plan_err};
use parquet::file::properties::WriterVersion;
use sail_common_datafusion::catalog::CatalogTableColumnIdentity;
use sail_common_datafusion::datasource::{
    MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN, RowLevelCommand,
};
use serde::{Deserialize, Serialize};

use crate::options::r#gen::DeltaWriteOptions;
use crate::options::{DeltaCompressionCodec, PARQUET_WRITER_VERSION};
use crate::spec::TableProperties;

/// Options for the Delta Lake writer execution plan.
///
/// This is a subset of `DeltaWriteOptions` containing only the fields used
/// during physical writing. It derives serde for use in the physical plan.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaWriterExecOptions {
    pub target_file_size: u64,
    pub write_batch_size: std::num::NonZeroUsize,
    #[serde(default)]
    pub compression: DeltaCompressionCodec,
    #[serde(default)]
    pub max_records_per_file: Option<NonZeroU64>,
    #[serde(default)]
    pub parquet_writer_version: Option<String>,
    #[serde(default)]
    pub session_parquet_writer_version: Option<String>,
    #[serde(default)]
    pub session_string_prefix_length: Option<String>,
    /// Check for a concurrent version-zero commit before writing any data files.
    #[serde(default)]
    pub discover_existing: bool,
    pub merge_schema: bool,
    pub change_data: bool,
    /// The planner added row-level operation tags or source counts to the input.
    /// The same names are valid user and materialized row tracking columns in other plans.
    #[serde(default)]
    pub row_level_command: Option<RowLevelCommand>,
    #[serde(default)]
    pub merge_change_data_preimage: Option<String>,
    #[serde(default)]
    pub change_data_row_tags: bool,
    #[serde(default)]
    pub replace_matching: bool,
    #[serde(default)]
    pub merge_on_read: bool,
    #[serde(default)]
    pub overwrite_schema: Option<bool>,
    pub replace_where: Option<String>,
    #[serde(default)]
    pub generation_expressions: HashMap<String, String>,
    #[serde(default)]
    pub default_expressions: HashMap<String, String>,
    #[serde(default)]
    pub target_nullability: HashMap<String, bool>,
    #[serde(default)]
    pub identity_columns: HashMap<String, CatalogTableColumnIdentity>,
    #[serde(default)]
    pub cluster_by: Option<Vec<Vec<String>>>,
    #[serde(default)]
    pub clustering_provider: Option<String>,
    #[serde(default)]
    pub clustering_zorder_by: Option<String>,
    #[serde(default)]
    pub enforce_v1_required_properties: bool,
    /// Input aliases for the row ID and commit version to materialize. The writer
    /// obtains their physical Parquet names from the pinned table metadata.
    #[serde(default)]
    pub materialized_row_tracking_columns: Option<(String, String)>,
}

impl TryFrom<DeltaWriteOptions> for DeltaWriterExecOptions {
    type Error = DataFusionError;

    fn try_from(options: DeltaWriteOptions) -> Result<Self> {
        let compression = options.effective_compression()?;
        let max_records_per_file = options.effective_max_records_per_file()?;
        Ok(Self::from_resolved(
            options,
            compression,
            max_records_per_file,
            true,
        ))
    }
}

impl DeltaWriterExecOptions {
    /// Build writer options for metadata-only plans (such as partition-only `DELETE` or
    /// no-op `OPTIMIZE`) that keep `DeltaWriterExec` in the plan shape but never write
    /// Parquet files. Session-level Parquet write settings are intentionally ignored.
    pub(crate) fn for_metadata_only(options: DeltaWriteOptions) -> Self {
        Self::from_resolved(options, DeltaCompressionCodec::default(), None, false)
    }

    fn from_resolved(
        options: DeltaWriteOptions,
        compression: DeltaCompressionCodec,
        max_records_per_file: Option<NonZeroU64>,
        include_session_parquet_settings: bool,
    ) -> Self {
        Self {
            target_file_size: options.target_file_size,
            write_batch_size: options.write_batch_size,
            compression,
            max_records_per_file,
            parquet_writer_version: options.parquet_writer_version,
            session_parquet_writer_version: include_session_parquet_settings
                .then_some(options.session_parquet_writer_version)
                .flatten(),
            session_string_prefix_length: include_session_parquet_settings
                .then_some(options.session_string_prefix_length)
                .flatten(),
            discover_existing: false,
            merge_schema: options.merge_schema,
            change_data: false,
            row_level_command: None,
            merge_change_data_preimage: None,
            change_data_row_tags: false,
            replace_matching: false,
            merge_on_read: false,
            overwrite_schema: options.overwrite_schema,
            replace_where: options.replace_where,
            generation_expressions: HashMap::new(),
            default_expressions: HashMap::new(),
            target_nullability: HashMap::new(),
            identity_columns: HashMap::new(),
            cluster_by: None,
            clustering_provider: None,
            clustering_zorder_by: None,
            enforce_v1_required_properties: false,
            materialized_row_tracking_columns: None,
        }
    }
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/util/TableParquetVersionOption.scala#L31-L61
    pub(super) fn writer_version(&self, properties: &TableProperties) -> Result<WriterVersion> {
        let explicit = self
            .parquet_writer_version
            .as_ref()
            .or_else(|| properties.unknown_properties.get(PARQUET_WRITER_VERSION));
        if explicit.is_none()
            && let Some(version) = properties.parquet_format_version
        {
            return Ok(version);
        }
        match explicit
            .or(self.session_parquet_writer_version.as_ref())
            .map(String::as_str)
        {
            None | Some("v1" | "PARQUET_1_0") => Ok(WriterVersion::PARQUET_1_0),
            Some("v2" | "PARQUET_2_0") => Ok(WriterVersion::PARQUET_2_0),
            Some(value) => plan_err!("Invalid {PARQUET_WRITER_VERSION}: {value}"),
        }
    }
    // SPDX-SnippetEnd

    pub(super) fn is_metric_column(&self, name: &str) -> bool {
        match name {
            OPERATION_COLUMN => {
                self.row_level_command.is_some()
                    || self.change_data_row_tags
                    || self.replace_matching
            }
            crate::datasource::PATH_COLUMN => self.replace_matching,
            MERGE_SOURCE_METRIC_COLUMN => self.row_level_command == Some(RowLevelCommand::Merge),
            _ => false,
        }
    }

    pub fn overwrite_schema_enabled(&self) -> bool {
        self.overwrite_schema.unwrap_or(false)
    }

    /// Attach column-level generation expressions resolved from the write input's
    /// logical schema.
    pub fn with_generation_expressions(
        mut self,
        generation_expressions: HashMap<String, String>,
    ) -> Self {
        self.generation_expressions = generation_expressions;
        self
    }

    /// Attach column-level default expressions resolved from the write input's
    /// logical schema.
    pub fn with_default_expressions(
        mut self,
        default_expressions: HashMap<String, String>,
    ) -> Self {
        self.default_expressions = default_expressions;
        self
    }

    pub fn with_target_nullability(mut self, target_nullability: HashMap<String, bool>) -> Self {
        self.target_nullability = target_nullability;
        self
    }

    pub fn with_identity_columns(
        mut self,
        identity_columns: HashMap<String, CatalogTableColumnIdentity>,
    ) -> Self {
        self.identity_columns = identity_columns;
        self
    }

    pub fn with_cluster_by(mut self, cluster_by: Option<Vec<Vec<String>>>) -> Self {
        self.cluster_by = cluster_by;
        self
    }

    pub fn with_clustering_provider(mut self, clustering_provider: Option<String>) -> Self {
        self.clustering_provider = clustering_provider;
        self
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};

    use super::*;

    #[test]
    fn writer_exec_options_serde_roundtrip() {
        let base = DeltaWriterExecOptions {
            target_file_size: 1024 * 1024,
            write_batch_size: NonZeroUsize::new(512).unwrap(),
            compression: DeltaCompressionCodec::Snappy,
            max_records_per_file: None,
            parquet_writer_version: None,
            session_parquet_writer_version: None,
            session_string_prefix_length: None,
            discover_existing: true,
            merge_schema: false,
            change_data: false,
            row_level_command: None,
            merge_change_data_preimage: None,
            change_data_row_tags: false,
            replace_matching: false,
            merge_on_read: false,
            overwrite_schema: None,
            replace_where: None,
            generation_expressions: HashMap::new(),
            default_expressions: HashMap::new(),
            target_nullability: HashMap::new(),
            identity_columns: HashMap::new(),
            cluster_by: None,
            clustering_provider: None,
            clustering_zorder_by: None,
            enforce_v1_required_properties: false,
            materialized_row_tracking_columns: None,
        };

        for codec in [
            DeltaCompressionCodec::Uncompressed,
            DeltaCompressionCodec::Snappy,
            DeltaCompressionCodec::Gzip,
            DeltaCompressionCodec::Brotli,
            DeltaCompressionCodec::Lz4Raw,
            DeltaCompressionCodec::Zstd,
        ] {
            for limit in [None, NonZeroU64::new(1), NonZeroU64::new(500)] {
                let mut opts = base.clone();
                opts.compression = codec;
                opts.max_records_per_file = limit;
                let encoded = serde_json::to_string(&opts).unwrap();
                let decoded: DeltaWriterExecOptions = serde_json::from_str(&encoded).unwrap();
                assert!(decoded.discover_existing);
                assert_eq!(decoded.compression, codec);
                assert_eq!(decoded.max_records_per_file, limit);
            }
        }

        // Backward-compatible defaults when optional fields are absent.
        let minimal = serde_json::json!({
            "target_file_size": 104857600,
            "write_batch_size": 1024,
            "merge_schema": false,
            "change_data": false,
            "replace_where": null
        });
        let decoded: DeltaWriterExecOptions = serde_json::from_value(minimal).unwrap();
        assert!(!decoded.discover_existing);
        assert_eq!(decoded.compression, DeltaCompressionCodec::Snappy);
        assert_eq!(decoded.max_records_per_file, None);
    }
}
