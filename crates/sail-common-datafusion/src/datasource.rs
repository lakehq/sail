// SPDX-License-Identifier: Apache-2.0

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{FieldRef, Fields, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::plan_datafusion_err;
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr::{
    LexOrdering, LexRequirement, PhysicalSortRequirement, create_physical_sort_exprs,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{
    Constraints, DFSchema, DFSchemaRef, Result, not_impl_datafusion_err, plan_err,
};
use datafusion_expr::expr::Sort;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{Expr, TableSource};
use sail_common::table::SaveMode;
use serde::{Deserialize, Serialize};

use crate::catalog::{CatalogPartitionField, ExistingCatalogSchema, LakehouseExecutionContext};
use crate::extension::SessionExtension;
use crate::lakesource::{LakeSource, LakeSourceCreateTableColumn};
use crate::logical_expr::ExprWithSource;

/// File path metadata column for row-level modifications (MERGE, UPDATE, DELETE).
pub const MERGE_FILE_COLUMN: &str = "__sail_file_path";

/// File-local row index metadata column for row-level modifications that write deletion vectors.
pub const MERGE_ROW_INDEX_COLUMN: &str = "__sail_file_row_index";

/// Row-level operation type column appended to expanded row-level write output.
///
/// This is internal Sail metadata. Source writers may use it to route rows,
/// collect operation metrics, or produce low-level delete artifacts, but must
/// remove it before persisting user data.
/// Value is one of the [`RowLevelOperationType`] integer constants.
pub const OPERATION_COLUMN: &str = "__sail_operation_type";

/// Reserved private write option name. User-visible option layers must reject this key.
pub const CATALOG_TABLE_OPTION: &str = "__sail.catalog.table";

/// Internal column carrying pre-aggregated MERGE source row counts on
/// [`RowLevelOperationType::SourceMetric`] rows.
pub const MERGE_SOURCE_METRIC_COLUMN: &str = "__sail_merge_source_metric";

/// A layer of options that can be applied to a data source.
/// Multiple layers are used to represent different sources of options,
/// applied in order so that later layers override earlier ones.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum OptionLayer {
    /// Options stored as table properties in a catalog.
    TablePropertyList { items: Vec<(String, String)> },
    /// Options provided by the data source operation.
    OptionList { items: Vec<(String, String)> },
    /// The location of the data source.
    TableLocation { value: String },
    /// Time travel: read data as of a specific timestamp.
    AsOfTimestamp { value: DateTime<Utc> },
    /// Time travel: read data as of a specific integer version.
    AsOfIntegerVersion { value: i64 },
    /// Time travel: read data as of a specific string version (e.g. a branch or tag name).
    AsOfStringVersion { value: String },
}

impl OptionLayer {
    /// Converts this option layer into an opaque key-value map.
    ///
    /// This is used when a data source consumes untyped key-value options.
    /// The returned map can be passed to code that accepts `HashMap<String, String>`.
    pub fn into_opaque_options(self) -> HashMap<String, String> {
        match self {
            OptionLayer::TablePropertyList { items } => items
                .into_iter()
                .map(|(key, value)| {
                    if let Some(key) = key.strip_prefix("option.") {
                        (key.to_string(), value)
                    } else {
                        (key, value)
                    }
                })
                .collect(),
            OptionLayer::OptionList { items } => items.into_iter().collect(),
            OptionLayer::TableLocation { .. }
            | OptionLayer::AsOfTimestamp { .. }
            | OptionLayer::AsOfIntegerVersion { .. }
            | OptionLayer::AsOfStringVersion { .. } => HashMap::new(),
        }
    }
}

/// Internal row intent tag for row-level write plans.
///
/// The numeric values are not storage protocol values. They are stable within
/// Sail physical plans so logical expansion and source writers can share
/// a compact representation of per-row intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum RowLevelOperationType {
    /// Existing target row is rewritten unchanged.
    Copy = 0,
    /// Existing target row is deleted.
    Delete = 1,
    /// Existing target row is rewritten with updated values.
    Update = 2,
    /// Source row is inserted as a new target row.
    Insert = 3,
    /// Source row participates in metrics or checks but is not written.
    Noop = 4,
    /// Matched target row is deleted by a MERGE clause.
    MatchedDelete = 5,
    /// Matched target row is updated by a MERGE clause.
    MatchedUpdate = 6,
    /// Target-only row is deleted by a MERGE clause.
    NotMatchedBySourceDelete = 7,
    /// Target-only row is updated by a MERGE clause.
    NotMatchedBySourceUpdate = 8,
    /// Metric-only row carrying a MERGE source row count.
    SourceMetric = 9,
}

impl RowLevelOperationType {
    pub const fn as_i32(self) -> i32 {
        self as i32
    }
}

impl TryFrom<i32> for RowLevelOperationType {
    type Error = i32;

    fn try_from(value: i32) -> std::result::Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Copy),
            1 => Ok(Self::Delete),
            2 => Ok(Self::Update),
            3 => Ok(Self::Insert),
            4 => Ok(Self::Noop),
            5 => Ok(Self::MatchedDelete),
            6 => Ok(Self::MatchedUpdate),
            7 => Ok(Self::NotMatchedBySourceDelete),
            8 => Ok(Self::NotMatchedBySourceUpdate),
            9 => Ok(Self::SourceMetric),
            value => Err(value),
        }
    }
}

impl TryFrom<i64> for RowLevelOperationType {
    type Error = i64;

    fn try_from(value: i64) -> std::result::Result<Self, Self::Error> {
        let value_i32 = i32::try_from(value).map_err(|_| value)?;
        Self::try_from(value_i32).map_err(i64::from)
    }
}

/// Storage mode selected by a lake source for a row-level write.
///
/// Metadata-only optimizations may bypass row materialization in either mode.
/// When rows must be materialized, `CopyOnWrite` rewrites affected data files,
/// while `MergeOnRead` writes row-level delete artifacts alongside new data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum RowLevelWriteMode {
    CopyOnWrite,
    MergeOnRead,
}

/// Returns true for lakehouse formats that support row-level modifications.
pub fn is_lakehouse_format(format: &str) -> bool {
    format.eq_ignore_ascii_case("delta") || format.eq_ignore_ascii_case("iceberg")
}

/// Implemented by [`TableSource`]s that can expose a per-row file path column
/// for row-level modifications (MERGE targeted rewrite).
pub trait MergeCapableSource: Send + Sync {
    /// Returns the file column name if already configured.
    fn file_column_name(&self) -> Option<&str>;

    /// Returns a reconfigured source with the file column enabled.
    fn with_file_column(&self, name: &str) -> Result<Arc<dyn TableSource>>;

    /// Returns the file-local row index column name if already configured.
    fn row_index_column_name(&self) -> Option<&str>;

    /// Returns a reconfigured source with the file-local row index column enabled.
    fn with_row_index_column(&self, name: &str) -> Result<Arc<dyn TableSource>>;
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct TableDefinitionReplace {
    pub columns: Vec<LakeSourceCreateTableColumn>,
    pub comment: Option<String>,
    pub properties: Vec<(String, String)>,
    pub partition_by: Vec<CatalogPartitionField>,
    pub replace_metadata: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_catalog_schema: Option<ExistingCatalogSchema>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub enum SinkMode {
    ReplaceTable {
        replacement: Box<crate::catalog::TableReplacement>,
        /// Preserve the requested write semantics while staging the initial snapshot.
        mode: SaveMode,
        /// V1 saveAsTable(overwrite) can stage a missing name without redefining existing storage.
        replace_metadata: bool,
        /// The session resolver governs matching against the prior table definition.
        case_sensitive: bool,
    },
    /// Creates a catalog-staged table with the first commit of the write and registers
    /// it in the catalog after the commit succeeds.
    CreateStagedTable {
        info: Box<crate::lakesource::LakeSourceCreateTableInfo>,
        /// When true (e.g. `SaveMode::Ignore`), concurrent table creation before
        /// registration is ignored rather than failing with `AlreadyExists`.
        ignore_if_exists: bool,
    },
    ReplaceTableDefinition(Box<TableDefinitionReplace>),
    ErrorIfExists,
    IgnoreIfExists,
    Append,
    Overwrite,
    OverwriteIf {
        condition: Box<ExprWithSource>,
    },
    /// A resolved predicate over the source and target rows.
    OverwriteOn {
        condition: Box<ExprWithSource>,
        case_sensitive: bool,
        /// Trailing original source columns used only by the predicate.
        predicate_columns: usize,
    },
    OverwriteUsing {
        columns: Vec<String>,
        case_sensitive: bool,
        /// Original field order for struct keys in by-name writes.
        source_keys: Vec<FieldRef>,
    },
    OverwritePartitions,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum PhysicalSinkMode {
    ErrorIfExists,
    IgnoreIfExists,
    Append,
    Overwrite,
    OverwriteIf {
        /// Driver-side logical predicate. Omitted on remote workers.
        condition: Option<Box<ExprWithSource>>,
        /// SQL source string used by commit metadata.
        source: Option<String>,
    },
    OverwritePartitions,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct BucketBy {
    pub columns: Vec<String>,
    pub num_buckets: usize,
}

/// A literal catalog location and its values in declared partition column order.
#[derive(Debug, Clone)]
pub struct RegisteredPartition {
    pub location: Option<String>,
    pub values: Vec<datafusion_common::ScalarValue>,
}

/// Information required to create a data source.
#[derive(Debug, Clone)]
pub struct SourceInfo {
    pub paths: Vec<String>,
    /// Unified lakehouse catalog context for catalog-coordinated reads.
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    /// The (optional) schema of the data source including partitioning columns.
    pub schema: Option<Schema>,
    pub constraints: Constraints,
    pub partition_by: Vec<String>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    /// The layers of options for the data source.
    /// A later layer can override earlier ones.
    pub options: Vec<OptionLayer>,
    /// Whether reads match the requested columns case-sensitively against the
    /// physical file schema. Spark defaults to case-insensitive matching
    /// (`spark.sql.caseSensitive=false`). This only affects formats that
    /// reconcile a requested schema against files on read (e.g. Parquet); it is
    /// inert for formats that resolve their schema from metadata.
    pub read_case_sensitive: bool,
    /// The table snapshots that the reads of the statement share, for a read of the data
    /// of a table.
    pub snapshot_pins: Option<Arc<LakeSnapshotPins>>,
}

/// Per-statement table snapshot pins, keyed by format-specific key and snapshot types,
/// so that all reads (and self-reading writes) of a table in one statement share one snapshot.
#[derive(Debug, Default)]
pub struct LakeSnapshotPins {
    snapshots: Mutex<HashMap<TypeId, Box<dyn Any + Send + Sync>>>,
}

impl LakeSnapshotPins {
    /// Returns the pinned snapshot for `key`, if one was recorded in this statement.
    pub fn get<K, V>(&self, key: &K) -> Result<Option<Arc<V>>>
    where
        K: Eq + Hash + Send + Sync + 'static,
        V: Send + Sync + 'static,
    {
        let snapshots = self
            .snapshots
            .lock()
            .map_err(|_| plan_datafusion_err!("lake snapshot pins poisoned"))?;
        let Some(map) = snapshots.get(&TypeId::of::<(K, V)>()) else {
            return Ok(None);
        };
        let Some(map) = map.downcast_ref::<HashMap<K, Arc<V>>>() else {
            return Ok(None);
        };
        Ok(map.get(key).cloned())
    }

    /// Records the pinned snapshot for `key` in this statement.
    pub fn insert<K, V>(&self, key: K, snapshot: Arc<V>) -> Result<()>
    where
        K: Eq + Hash + Send + Sync + 'static,
        V: Send + Sync + 'static,
    {
        let mut snapshots = self
            .snapshots
            .lock()
            .map_err(|_| plan_datafusion_err!("lake snapshot pins poisoned"))?;
        let map = snapshots
            .entry(TypeId::of::<(K, V)>())
            .or_insert_with(|| Box::new(HashMap::<K, Arc<V>>::new()));
        if let Some(map) = map.downcast_mut::<HashMap<K, Arc<V>>>() {
            map.insert(key, snapshot);
        }
        Ok(())
    }
}

impl SourceInfo {
    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table())
    }
}

/// Configuration for synchronizing external catalog table and partition metadata
/// during a listing file write commit.
#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct CatalogFileCommit {
    pub catalog_table: Vec<String>,
    pub table_url: String,
    /// Canonical data source format being written (e.g., `"parquet"`, `"csv"`, `"json"`, `"text"`).
    pub write_format: String,
    /// Effective format write options used to validate compatibility with existing partition SerDes.
    pub write_options: Vec<(String, String)>,
    /// Effective table-level format read options inherited by partitions without explicit SerDe overrides.
    pub table_options: Vec<(String, String)>,
    /// Whether the catalog table existed at planning time, including before a replacement.
    pub is_existing_table: bool,
    /// Partition column names in table partition key order.
    pub partition_columns: Vec<String>,
    /// Static partition values in table partition key order (`None` for dynamic columns).
    pub static_partition: Vec<Option<String>>,
    /// JSON-serialized `CreateTableOptions` when creating or replacing a Hive-style table on commit.
    pub replace_table_json: Option<String>,
    /// Optional table-level `pathGlobFilter` applied when inspecting existing partition files.
    pub path_glob_filter: Option<String>,
}

/// References in an unevaluated Delta append `replaceWhere` predicate.
/// The writer checks table and option conflicts before reporting parse errors.
#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub enum DeltaAppendPredicate {
    Columns {
        names: Vec<String>,
        case_sensitive: bool,
    },
    DataFilter,
    Invalid(String),
}

/// Information required to create a data writer.
#[derive(Debug, Clone)]
pub struct SinkInfo {
    pub input: LogicalPlan,
    /// Target identities omitted by this write, independent of input field metadata.
    pub identity_columns_to_track: Vec<String>,
    /// SQL INSERT has a format-selected result, unlike CTAS and internal writes.
    pub sql_insert: bool,
    /// Schema-only table DDL that commits metadata without writing data files.
    pub metadata_only: bool,
    pub mode: SinkMode,
    pub delta_append_predicate: Option<DeltaAppendPredicate>,
    /// A Delta overwrite must fail validation unless its transaction is already committed.
    pub delta_retry_validation_error: Option<crate::error::WriteValidationError>,
    pub partition_by: Vec<CatalogPartitionField>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    /// Liquid clustering columns: `None` = not specified, `Some(vec![])` = CLUSTER BY NONE,
    /// `Some(cols)` = CLUSTER BY (cols).
    pub cluster_by: Option<Vec<Vec<String>>>,
    /// The sets of options for the data sink.
    /// A later set of options can override earlier ones.
    /// The path for the sink is stored under the `"path"` key in options.
    pub options: Vec<OptionLayer>,
    /// Unified lakehouse catalog context for catalog-coordinated writes.
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    /// The table snapshots that the reads of the statement read, so that a write that reads
    /// its own table writes on the snapshot that it read.
    pub snapshot_pins: Option<Arc<LakeSnapshotPins>>,
    /// Static partition `(column, formatted_value)` prefix for listing static partition overwrite.
    pub overwrite_static_partition: Vec<(String, String)>,
    /// External catalog table and partition commit metadata for listing file writes.
    pub catalog_commit: Option<CatalogFileCommit>,
}

impl SinkInfo {
    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table())
    }
}

/// Information required to create a physical data writer directly from an [`ExecutionPlan`],
/// without constructing an intermediate DataFusion [`LogicalPlan`] or `MemTable`.
#[derive(Debug, Clone)]
pub struct PhysicalSinkInfo {
    pub input: Arc<dyn ExecutionPlan>,
    /// Target identities omitted by this write, independent of input field metadata.
    pub identity_columns_to_track: Vec<String>,
    /// SQL INSERT has a format-selected result, unlike CTAS and internal writes.
    pub sql_insert: bool,
    /// Schema-only table DDL that commits metadata without writing data files.
    pub metadata_only: bool,
    pub mode: SinkMode,
    pub delta_append_predicate: Option<DeltaAppendPredicate>,
    /// A Delta overwrite must fail validation unless its transaction is already committed.
    pub delta_retry_validation_error: Option<crate::error::WriteValidationError>,
    pub partition_by: Vec<CatalogPartitionField>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    /// Liquid clustering columns: `None` = not specified, `Some(vec![])` = CLUSTER BY NONE,
    /// `Some(cols)` = CLUSTER BY (cols).
    pub cluster_by: Option<Vec<Vec<String>>>,
    /// The sets of options for the data sink.
    /// A later set of options can override earlier ones.
    /// The path for the sink is stored under the `"path"` key in options.
    pub options: Vec<OptionLayer>,
    /// Unified lakehouse catalog context for catalog-coordinated writes.
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    /// The table snapshots that the reads of the statement read, so that a write that reads
    /// its own table writes on the snapshot that it read.
    pub snapshot_pins: Option<Arc<LakeSnapshotPins>>,
    /// Static partition `(column, formatted_value)` prefix for listing static partition overwrite.
    pub overwrite_static_partition: Vec<(String, String)>,
    /// External catalog table and partition commit metadata for listing file writes.
    pub catalog_commit: Option<CatalogFileCommit>,
}

impl PhysicalSinkInfo {
    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table())
    }
}

/// Information required to create a logical DELETE plan for a lake source.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct DeleteInfo {
    pub target_plan: Arc<LogicalPlan>,
    pub target: RowLevelTarget,
    pub condition: Option<ExprWithSource>,
    pub input_schema: DFSchemaRef,
    pub resolved_target_field_names: Vec<String>,
    pub case_sensitive: bool,
}

/// Information required to create a logical UPDATE plan for a lake source.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct UpdateInfo {
    pub target_plan: Arc<LogicalPlan>,
    pub target: RowLevelTarget,
    pub condition: Option<ExprWithSource>,
    pub assignments: Vec<UpdateAssignment>,
    pub input_schema: DFSchemaRef,
    pub resolved_target_field_names: Vec<String>,
    pub case_sensitive: bool,
    pub generated_column_exprs: Vec<(String, Expr)>,
    pub check_constraint_exprs: Vec<DeltaCheckConstraintExpr>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct UpdateAssignment {
    pub column: String,
    pub value: Expr,
}

/// Information required to create a logical MERGE plan for a lake source.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct MergeInfo {
    pub target: Arc<LogicalPlan>,
    pub source: Arc<LogicalPlan>,
    pub options: MergeIntoOptions,
    pub input_schema: DFSchemaRef,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeIntoOptions {
    pub target_alias: Option<String>,
    pub source_alias: Option<String>,
    pub target: RowLevelTarget,
    pub with_schema_evolution: bool,
    pub merge_nested_type_coercion: bool,
    pub case_sensitive: bool,
    /// The time zone of the session, in which TIMESTAMP values cast to TIMESTAMP_NTZ.
    pub session_timezone: Arc<str>,
    /// Resolved logical schemas from analysis time (before any rewrites)
    pub resolved_target_schema: DFSchemaRef,
    pub resolved_source_schema: DFSchemaRef,
    /// User-facing field names for target and source, resolved from opaque IDs
    /// at plan resolution time. Used by MERGE expansion to map opaque IDs back
    /// to real column names without the fragile recover-field-names heuristic.
    pub resolved_target_field_names: Vec<String>,
    pub resolved_source_field_names: Vec<String>,
    /// Target fields in write order, including changes approved during MERGE analysis.
    pub write_fields: Fields,
    /// User-facing source column name and its collision-free internal alias.
    pub source_column_aliases: Vec<(String, String)>,
    pub on_condition: ExprWithSource,
    pub matched_clauses: Vec<MergeMatchedClause>,
    pub not_matched_by_source_clauses: Vec<MergeNotMatchedBySourceClause>,
    pub not_matched_by_target_clauses: Vec<MergeNotMatchedByTargetClause>,
    /// Pre-analyzed join equality keys extracted from the ON condition (target, source)
    pub join_key_pairs: Vec<(Expr, Expr)>,
    /// Residual predicates from the ON condition that are not equality join keys
    pub residual_predicates: Vec<Expr>,
    /// Predicates from ON that only touch target columns (useful for early pruning)
    pub target_only_predicates: Vec<Expr>,
    /// Precomputed file-level pruning predicates derived from bounded source join keys.
    pub key_file_predicates: Vec<Expr>,
    /// Generation expressions for generated columns in the target table.
    /// Each entry is `(column_name, resolved_expr)` where `resolved_expr` initially
    /// references target schema field IDs and is rewritten to actual column names
    /// by MERGE expansion before being applied as a post-processing projection.
    pub generated_column_exprs: Vec<(String, Expr)>,
    /// Validated identity metadata from the target snapshot. Names initially reference
    /// resolved field IDs and are normalized during MERGE expansion.
    pub identity_columns: Vec<(String, crate::catalog::CatalogTableColumnIdentity)>,
    /// Resolved target column defaults used by explicit MERGE inserts.
    pub default_column_exprs: Vec<(String, Expr)>,
    /// Delta CHECK constraint expressions for the target table.
    pub check_constraint_exprs: Vec<DeltaCheckConstraintExpr>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct RowLevelTarget {
    pub table_name: Vec<String>,
    pub format: String,
    pub location: String,
    pub partition_by: Vec<String>,
    pub options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeMatchedClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeMatchedAction,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum MergeMatchedAction {
    Delete,
    UpdateAll,
    UpdateSet(Vec<MergeAssignment>),
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeNotMatchedBySourceClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeNotMatchedBySourceAction,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum MergeNotMatchedBySourceAction {
    Delete,
    UpdateSet(Vec<MergeAssignment>),
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeNotMatchedByTargetClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeNotMatchedByTargetAction,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum MergeNotMatchedByTargetAction {
    InsertAll,
    InsertColumns {
        columns: Vec<String>,
        values: Vec<Expr>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeAssignment {
    /// User-facing target name, including for newly added fields.
    pub column: String,
    pub value: Expr,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct DeltaCheckConstraintExpr {
    pub name: String,
    pub expression: String,
    pub expr: Expr,
    pub violation: DeltaConstraintViolation,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum DeltaConstraintViolation {
    Check,
    NotNull { column: String },
    Invariant { column: String },
    ReplaceWhere,
}

/// Returns a case-insensitive write option from the highest-precedence matching layer.
pub fn find_write_option<'a>(options: &'a [OptionLayer], key: &str) -> Option<&'a str> {
    options.iter().rev().find_map(|layer| {
        let OptionLayer::OptionList { items } = layer else {
            return None;
        };
        items
            .iter()
            .rev()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, value)| value.as_str())
    })
}

/// Returns the destination accepted by a data source sink.
pub fn find_path_in_options(options: &[OptionLayer]) -> Option<String> {
    ["path", "location"].into_iter().find_map(|key| {
        find_write_option(options, key)
            .filter(|value| !value.trim().is_empty())
            .map(str::to_string)
    })
}

/// The kind of row-level write command being executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RowLevelCommand {
    Truncate,
    Delete,
    Update,
    Merge,
}

/// A named data source that plans logical reads and writes.
#[async_trait]
pub trait DataSource: Send + Sync {
    /// Returns the name of the data source.
    fn name(&self) -> &str;

    /// Returns this data source's lake capability, if supported.
    ///
    /// The owned receiver keeps the source alive while callers use the
    /// capability across asynchronous operations.
    fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
        None
    }

    /// Returns an optional format-owned metadata rewriter for exact metadata-only aggregates,
    /// metadata grouping, and empty-projection limits.
    fn metadata_rewriter(&self) -> Option<Box<dyn crate::logical_rewriter::LogicalRewriter>> {
        None
    }

    /// Creates a logical [`TableSource`] for read.
    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>>;

    /// Whether catalog partition metadata controls ordinary reads of this data source.
    fn supports_registered_partitions(&self) -> bool {
        false
    }

    /// Creates a file source for registered partitions in one object store.
    async fn create_partitioned_source(
        &self,
        _ctx: &dyn Session,
        _info: SourceInfo,
        _partitions: Vec<RegisteredPartition>,
    ) -> Result<Arc<dyn TableSource>> {
        Err(not_impl_datafusion_err!(
            "registered partition reads for {}",
            self.name()
        ))
    }

    /// Discover a file table's columns and directory partitions in one listing.
    /// Other data sources can leave schema discovery to their own metadata APIs.
    async fn infer_file_table_schema(
        &self,
        _ctx: &dyn Session,
        _info: SourceInfo,
    ) -> Result<Option<(SchemaRef, Vec<String>)>> {
        Ok(None)
    }

    /// Parse a raw Hive partition directory token into a typed scalar value
    /// using the listing reader's partition-value parsing and timezone rules.
    fn parse_partition_value(
        &self,
        _value: &str,
        _field: &datafusion::arrow::datatypes::Field,
        _time_zone: Option<&str>,
    ) -> Result<Option<datafusion_common::ScalarValue>> {
        Ok(None)
    }

    /// Infers the logical schema for planning without requiring callers to construct a read source.
    async fn infer_schema(&self, ctx: &dyn Session, info: SourceInfo) -> Result<SchemaRef> {
        Ok(self.create_source(ctx, info).await?.schema())
    }

    /// Validates write options before catalog table creation or replacement staging.
    fn validate_write_options(
        &self,
        _ctx: &dyn Session,
        _options: &[OptionLayer],
        _is_replace: bool,
    ) -> Result<()> {
        Ok(())
    }

    /// Creates a logical plan for write.
    async fn create_writer(&self, ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan>;

    /// Marks a `TableSource` as requiring file provenance so scans disable metadata-only
    /// row-count shortcuts when input file metadata functions are requested.
    fn with_input_file_metadata_required(
        &self,
        source: Arc<dyn TableSource>,
    ) -> Arc<dyn TableSource> {
        source
    }

    /// Creates a physical execution plan for reading `source` without constructing a DataFusion
    /// `LogicalPlan` or `TableScan`.
    async fn create_physical_scan(
        &self,
        ctx: &dyn Session,
        source: Arc<dyn TableSource>,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let provider = source_as_provider(&source)?;
        provider.scan(ctx, projection, filters, limit).await
    }

    /// Creates a physical execution plan for writing `info.input` directly without constructing
    /// a DataFusion `LogicalPlan` or materializing into a `MemTable`.
    async fn create_physical_writer(
        &self,
        _ctx: &dyn Session,
        _info: PhysicalSinkInfo,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(not_impl_datafusion_err!(
            "physical writer for {}",
            self.name()
        ))
    }
}

/// Thread-safe registry of named data and lake sources.
#[derive(Default)]
pub struct DataSourceRegistry {
    sources: RwLock<HashMap<String, Arc<dyn DataSource>>>,
}

impl DataSourceRegistry {
    pub fn new() -> Self {
        Self {
            sources: RwLock::new(HashMap::new()),
        }
    }

    pub fn register_data_source(&self, source: Arc<dyn DataSource>) -> Result<()> {
        let mut sources = self
            .sources
            .write()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        let name = source.name().to_lowercase();
        sources.insert(name, source);
        Ok(())
    }

    pub fn get_data_source(&self, name: &str) -> Result<Arc<dyn DataSource>> {
        self.get_data_source_if_registered(name)?
            .ok_or_else(|| missing_data_source_error(name))
    }

    pub fn get_data_source_if_registered(&self, name: &str) -> Result<Option<Arc<dyn DataSource>>> {
        let sources = self
            .sources
            .read()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        let normalized = name.to_lowercase();
        // Spark's legacy JSON provider names still occur in saved client configurations.
        let canonical = match normalized.as_str() {
            "org.apache.spark.sql.json"
            | "org.apache.spark.sql.json.defaultsource"
            | "org.apache.spark.sql.execution.datasources.json"
            | "org.apache.spark.sql.execution.datasources.json.defaultsource"
            | "org.apache.spark.sql.execution.datasources.json.jsonfileformat" => "json",
            "org.apache.spark.sql.parquet"
            | "org.apache.spark.sql.parquet.defaultsource"
            | "org.apache.spark.sql.execution.datasources.parquet"
            | "org.apache.spark.sql.execution.datasources.parquet.defaultsource"
            | "org.apache.spark.sql.execution.datasources.parquet.parquetfileformat" => "parquet",
            "org.apache.spark.sql.csv"
            | "org.apache.spark.sql.csv.defaultsource"
            | "org.apache.spark.sql.execution.datasources.csv"
            | "org.apache.spark.sql.execution.datasources.csv.defaultsource"
            | "org.apache.spark.sql.execution.datasources.csv.csvfileformat" => "csv",
            "org.apache.spark.sql.text"
            | "org.apache.spark.sql.text.defaultsource"
            | "org.apache.spark.sql.execution.datasources.text"
            | "org.apache.spark.sql.execution.datasources.text.defaultsource"
            | "org.apache.spark.sql.execution.datasources.text.textfileformat" => "text",
            "org.apache.spark.sql.avro"
            | "org.apache.spark.sql.avro.defaultsource"
            | "org.apache.spark.sql.avro.avrofileformat" => "avro",
            _ => &normalized,
        };
        Ok(sources.get(canonical).cloned())
    }

    pub fn get_lake_source(&self, name: &str) -> Result<Arc<dyn LakeSource>> {
        let source = {
            let sources = self
                .sources
                .read()
                .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
            sources
                .get(&name.to_lowercase())
                .cloned()
                .ok_or_else(|| missing_lake_source_error(name))?
        };
        source.as_lake_source().ok_or_else(|| {
            not_impl_datafusion_err!("Data source '{name}' does not support lake operations")
        })
    }

    /// Returns the optional lakehouse capability for a registered data source.
    pub fn get_lake_source_if_supported(&self, name: &str) -> Result<Option<Arc<dyn LakeSource>>> {
        let sources = self
            .sources
            .read()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        Ok(sources
            .get(&name.to_lowercase())
            .cloned()
            .and_then(|source| source.as_lake_source()))
    }

    pub fn lake_sources(&self) -> Result<Vec<(String, Arc<dyn LakeSource>)>> {
        let sources = self
            .sources
            .read()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        let mut lake_sources = sources
            .iter()
            .filter_map(|(name, source)| {
                source
                    .clone()
                    .as_lake_source()
                    .map(|source| (name.clone(), source))
            })
            .collect::<Vec<_>>();
        lake_sources.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        Ok(lake_sources)
    }
}

fn missing_data_source_error(name: &str) -> datafusion::common::DataFusionError {
    let (module, class_name, label) = match name.to_ascii_lowercase().as_str() {
        "jdbc" => ("jdbc", "JdbcDataSource", "JDBC"),
        "kafka" => ("kafka", "KafkaDataSource", "Kafka"),
        _ => return plan_datafusion_err!("No data source found for: {name}"),
    };
    plan_datafusion_err!(
        "No data source found for: {name}. \
         The {label} data source is provided by pysail and must be registered before use: \
         `from pysail.spark.datasource.{module} import {class_name}`; \
         `spark.dataSource.register({class_name})`"
    )
}

fn missing_lake_source_error(name: &str) -> datafusion::common::DataFusionError {
    plan_datafusion_err!("No lake source found for: {name}")
}

impl SessionExtension for DataSourceRegistry {
    fn name() -> &'static str {
        "DataSourceRegistry"
    }
}

pub fn create_sort_order(
    session: &dyn Session,
    sort_by: Vec<Sort>,
    schema: &DFSchema,
) -> Result<Option<LexRequirement>> {
    let expr = create_physical_sort_exprs(
        sort_by.as_slice(),
        schema,
        session.execution_props(),
        &PhysicalPlanningContext::default(),
    )?;
    let ordering = LexOrdering::new(expr);
    if let Some(ordering) = ordering {
        Ok(LexRequirement::new(
            ordering
                .into_iter()
                .map(PhysicalSortRequirement::from)
                .collect::<Vec<_>>(),
        ))
    } else {
        Ok(None)
    }
}

/// Given a schema and a list of partition column names, returns the partition fields
/// and a schema with the partition columns removed.
pub fn get_partition_columns_and_file_schema(
    schema: &Schema,
    partition_by: Vec<String>,
) -> Result<(Vec<FieldRef>, Schema)> {
    let partition_fields = partition_by
        .into_iter()
        .map(|col| {
            let mut candidates = schema
                .fields()
                .iter()
                .filter(|f| f.name().eq_ignore_ascii_case(&col));
            match (candidates.next(), candidates.next()) {
                (Some(field), None) => Ok(field.clone()),
                _ => {
                    plan_err!("missing or ambiguous partition column: {col}")
                }
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let file_schema_fields = schema
        .fields()
        .iter()
        .filter(|f| {
            !partition_fields
                .iter()
                .any(|p| f.name().eq_ignore_ascii_case(p.name()))
        })
        .cloned()
        .collect::<Vec<_>>();
    let file_schema = Schema::new(file_schema_fields);
    Ok((partition_fields, file_schema))
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;

    use super::*;

    #[test]
    fn row_level_operation_type_decodes_typed_values() {
        let operations = [
            RowLevelOperationType::Copy,
            RowLevelOperationType::Delete,
            RowLevelOperationType::Update,
            RowLevelOperationType::Insert,
            RowLevelOperationType::Noop,
            RowLevelOperationType::MatchedDelete,
            RowLevelOperationType::MatchedUpdate,
            RowLevelOperationType::NotMatchedBySourceDelete,
            RowLevelOperationType::NotMatchedBySourceUpdate,
            RowLevelOperationType::SourceMetric,
        ];

        for operation in operations {
            assert_eq!(
                RowLevelOperationType::try_from(operation.as_i32()),
                Ok(operation)
            );
            assert_eq!(
                RowLevelOperationType::try_from(i64::from(operation.as_i32())),
                Ok(operation)
            );
        }
        assert_eq!(RowLevelOperationType::try_from(10_i32), Err(10));
        assert_eq!(RowLevelOperationType::try_from(i64::MAX), Err(i64::MAX));
    }

    struct TestDataSource;

    #[async_trait]
    impl DataSource for TestDataSource {
        fn name(&self) -> &str {
            "test"
        }

        async fn create_source(
            &self,
            _ctx: &dyn Session,
            _info: SourceInfo,
        ) -> Result<Arc<dyn TableSource>> {
            plan_err!("test source does not create tables")
        }

        async fn create_writer(&self, _ctx: &dyn Session, _info: SinkInfo) -> Result<LogicalPlan> {
            plan_err!("test source does not create writers")
        }
    }

    struct TestLakeSource;

    #[async_trait]
    impl DataSource for TestLakeSource {
        fn name(&self) -> &str {
            "test"
        }

        fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
            Some(self)
        }

        async fn create_source(
            &self,
            _ctx: &dyn Session,
            _info: SourceInfo,
        ) -> Result<Arc<dyn TableSource>> {
            plan_err!("test source does not create tables")
        }

        async fn create_writer(&self, _ctx: &dyn Session, _info: SinkInfo) -> Result<LogicalPlan> {
            plan_err!("test source does not create writers")
        }
    }

    impl LakeSource for TestLakeSource {}

    #[test]
    fn lake_snapshot_pins_separate_keys_and_value_types() -> Result<()> {
        #[derive(Debug, PartialEq, Eq, Hash)]
        struct TestKey(&'static str, bool);

        let pins = LakeSnapshotPins::default();
        let location = "memory:///d/";
        pins.insert(TestKey(location, false), Arc::new(1_i64))?;
        pins.insert(TestKey(location, true), Arc::new(2_i64))?;
        pins.insert(TestKey(location, false), Arc::new("other".to_string()))?;
        assert_eq!(
            pins.get::<_, i64>(&TestKey(location, false))?.as_deref(),
            Some(&1)
        );
        assert_eq!(
            pins.get::<_, i64>(&TestKey(location, true))?.as_deref(),
            Some(&2)
        );
        assert_eq!(
            pins.get::<_, String>(&TestKey(location, false))?
                .as_deref()
                .map(String::as_str),
            Some("other")
        );
        assert!(pins.get::<_, String>(&TestKey(location, true))?.is_none());
        assert!(
            pins.get::<_, i64>(&TestKey("memory:///e/", false))?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn lake_source_registration_replaces_an_ordinary_source() -> Result<()> {
        let registry = DataSourceRegistry::new();

        registry.register_data_source(Arc::new(TestDataSource))?;
        assert!(registry.get_data_source("test").is_ok());
        assert!(registry.get_lake_source("test").is_err());

        registry.register_data_source(Arc::new(TestLakeSource))?;
        assert!(registry.get_data_source("test").is_ok());
        assert!(registry.get_lake_source("test").is_ok());
        Ok(())
    }

    #[test]
    fn ordinary_data_source_registration_replaces_a_lake_source() -> Result<()> {
        let registry = DataSourceRegistry::new();
        registry.register_data_source(Arc::new(TestLakeSource))?;
        assert!(registry.get_lake_source("test").is_ok());

        registry.register_data_source(Arc::new(TestDataSource))?;
        assert!(registry.get_data_source("test").is_ok());
        assert!(registry.get_lake_source("test").is_err());
        Ok(())
    }

    #[test]
    fn ordinary_data_source_has_no_lake_capability() -> Result<()> {
        let registry = DataSourceRegistry::new();
        registry.register_data_source(Arc::new(TestDataSource))?;

        assert!(registry.get_data_source("test").is_ok());
        assert!(registry.get_lake_source_if_supported("test")?.is_none());
        assert!(matches!(
            registry.get_lake_source("test"),
            Err(datafusion_common::DataFusionError::NotImplemented(_))
        ));
        Ok(())
    }

    #[test]
    fn missing_python_data_source_error_includes_registration_hint()
    -> std::result::Result<(), String> {
        let registry = DataSourceRegistry::new();
        for (name, module, class_name) in [
            ("jdbc", "jdbc", "JdbcDataSource"),
            ("kafka", "kafka", "KafkaDataSource"),
            ("KAFKA", "kafka", "KafkaDataSource"),
        ] {
            let error = match registry.get_data_source(name) {
                Ok(_) => return Err(format!("expected missing {name} data source error")),
                Err(error) => error.to_string(),
            };
            assert!(error.contains(&format!("No data source found for: {name}")));
            assert!(error.contains(&format!(
                "from pysail.spark.datasource.{module} import {class_name}"
            )));
            assert!(error.contains(&format!("spark.dataSource.register({class_name})")));
        }
        Ok(())
    }

    #[test]
    fn missing_non_jdbc_data_source_error_stays_generic() -> std::result::Result<(), String> {
        let registry = DataSourceRegistry::new();
        let error = match registry.get_data_source("unknown") {
            Ok(_) => return Err("expected missing unknown data source error".to_string()),
            Err(error) => error.to_string(),
        };

        assert_eq!(
            error,
            "Error during planning: No data source found for: unknown"
        );
        Ok(())
    }

    #[test]
    fn missing_lake_source_error_stays_generic() -> std::result::Result<(), String> {
        let registry = DataSourceRegistry::new();
        let error = match registry.get_lake_source("unknown") {
            Ok(_) => return Err("expected missing unknown lake source error".to_string()),
            Err(error) => error.to_string(),
        };

        assert_eq!(
            error,
            "Error during planning: No lake source found for: unknown"
        );
        Ok(())
    }

    #[test]
    fn find_write_option_prefers_last_entry_within_and_across_layers() {
        let options = vec![
            OptionLayer::OptionList {
                items: vec![
                    ("path".to_string(), "/layer0-first".to_string()),
                    ("PATH".to_string(), "/layer0-last".to_string()),
                ],
            },
            OptionLayer::TablePropertyList {
                items: vec![("path".to_string(), "/table-prop".to_string())],
            },
        ];
        assert_eq!(find_write_option(&options, "path"), Some("/layer0-last"));
        assert_eq!(
            find_path_in_options(&options).as_deref(),
            Some("/layer0-last")
        );

        let layered = vec![
            OptionLayer::OptionList {
                items: vec![("path".to_string(), "/first".to_string())],
            },
            OptionLayer::OptionList {
                items: vec![
                    ("PATH".to_string(), "/second".to_string()),
                    ("path".to_string(), "/third".to_string()),
                ],
            },
        ];
        assert_eq!(find_write_option(&layered, "path"), Some("/third"));
        assert_eq!(find_path_in_options(&layered).as_deref(), Some("/third"));
    }
}
