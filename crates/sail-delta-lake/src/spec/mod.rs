// SPDX-License-Identifier: Apache-2.0

pub mod action_schema;
pub mod actions;
pub mod checkpoint;
pub mod checksum;
pub mod domain_metadata;
pub mod error;
pub mod fields;
pub mod inspection;
pub mod log;
pub mod metadata;
pub mod operation;
pub mod properties;
pub mod protocol;
pub mod schema;
pub mod statistics;
pub(crate) mod utils;
pub use action_schema::{
    add_struct_type, checkpoint_metadata_struct_type, deletion_vector_struct_type,
    domain_metadata_struct_type, metadata_struct_type, protocol_struct_type, remove_struct_type,
    sidecar_struct_type, transaction_struct_type,
};
pub use actions::{
    Action, Add, AddCDCFile, CheckpointMetadata, CommitAction, CommitInfo,
    DeletionVectorDescriptor, DomainMetadata, Remove, RemoveOptions, Sidecar, StorageType,
    Transaction,
};
pub(crate) use actions::{LogicalFileKey, logical_file_key};
pub use checkpoint::{CheckpointActionRow, LastCheckpointHint, LastCheckpointV2};
pub use checksum::{
    DEFAULT_FILE_SIZE_HISTOGRAM_BOUNDARIES, DELETED_RECORD_COUNTS_HISTOGRAM_BINS,
    DELETED_RECORD_COUNTS_HISTOGRAM_BOUNDARIES, DeletedRecordCountsHistogram, FileSizeHistogram,
    VersionChecksum, deletion_vectors_readable, deletion_vectors_writable,
};
pub use datafusion::arrow::datatypes::SchemaRef;
pub use domain_metadata::{
    CLUSTERING_DOMAIN_NAME, ClusteringDomain, ENABLE_ROW_TRACKING_KEY, EffectiveClusteringColumns,
    ExistingClusteringContext, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PREFIX, MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
    MATERIALIZED_ROW_ID_COLUMN_NAME_PREFIX, MISSING_ROW_ID_HIGH_WATER_MARK,
    ROW_TRACKING_DOMAIN_NAME, ROW_TRACKING_PRESERVED_TAG, ROW_TRACKING_SUSPENDED_KEY,
    RowTrackingDomain, clustering_columns, effective_clustering_columns_for_write,
    has_skipping_eligible_physical_column, parse_row_id_high_water_mark, physical_path_eq,
    resolve_logical_path, row_tracking_enabled, row_tracking_suspended,
    update_materialized_row_tracking_column_names,
};
pub use error::{CommitConflictError, DeltaError, DeltaResult, TransactionError};
pub(crate) use log::{CheckpointFileKind, parse_checkpoint_filename};
pub use log::{
    DELTA_LOG_DIR, LAST_CHECKPOINT_FILE, SIDECARS_DIR, checkpoint_path, checksum_path, commit_path,
    compacted_json_path, delta_log_file_path, delta_log_prefix_path, delta_log_root_path,
    is_compacted_json_filename, is_json_checkpoint_filename, is_uuid_checkpoint_filename,
    last_checkpoint_path, parse_checkpoint_version, parse_checksum_version, parse_commit_version,
    parse_compacted_json_versions, parse_version_prefix, sidecar_file_name, sidecar_file_path,
    sidecar_log_path, sidecars_dir_path, staged_commit_path, temp_commit_path,
    uuid_checkpoint_path, uuid_json_checkpoint_path,
};
pub use metadata::{Format, Metadata};
pub use operation::{DeltaOperation, MergePredicate, SaveMode, WriteOverwriteScope};
pub(crate) use properties::canonicalize_table_property_key;
pub use properties::{
    CheckpointPolicy, DataSkippingNumIndexedCols, IsolationLevel, TableProperties,
    canonicalize_and_validate_table_properties, resolve_data_skipping_num_indexed_cols,
    route_table_property_key,
};
pub use protocol::{Protocol, TableFeature};
pub use schema::{
    ArrayType, ColumnMappingMode, ColumnMetadataKey, ColumnName, DataType, DecimalType, MapType,
    MetadataValue, PrimitiveType, Schema, StructField, StructType,
};
pub use statistics::{
    ColumnCountStat, ColumnValueStat, MaxStat, MinStat, SelectedStatsColumn, StatValue, Stats,
    all_columns_stats_schema, column_path_starts_with, is_skipping_eligible_datatype,
    is_skipping_eligible_parquet_column, selected_stats_physical_paths, stats_schema,
};
pub(crate) use statistics::{parse_stats_json_array, parse_stats_json_array_in_tz};
pub(crate) use utils::{
    contains_timestampntz, contains_timestampntz_arrow, contains_variant, contains_variant_arrow,
};
