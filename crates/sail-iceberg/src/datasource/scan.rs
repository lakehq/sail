// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::catalog::Session;
use datafusion::common::scalar::ScalarValue;
use datafusion::common::stats::{ColumnStatistics, Precision, Statistics};
use datafusion::common::{Constraint, Constraints, Result, ToDFSchema, plan_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, ExprSchemable, TableProviderFilterPushDown};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use object_store::ObjectMeta;
use parquet::arrow::RowNumber;
use sail_cache::scope::ScopedParquetFileReaderFactory;
use sail_common_datafusion::scan::with_parquet_options;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionPhysicalExprAdapterFactoryWithMatching,
    StructFieldMatching,
};
use url::Url;

use crate::datasource::data_file_last_modified;
use crate::datasource::expressions::simplify_expr;
use crate::datasource::partition_defaults::{IdentityPartitionDefaults, create_data_scan};
use crate::datasource::predicate::Predicate;
use crate::datasource::type_converter::{iceberg_field_id, iceberg_schema_to_arrow};
use crate::io::StoreContext;
use crate::physical_plan::delete_apply_exec::IcebergDeleteApplyExec;
use crate::physical_plan::discovery_exec::IcebergDiscoveryExec;
use crate::physical_plan::manifest_scan_exec::{IcebergManifestScanExec, ManifestPruning};
use crate::physical_plan::merge_metadata_exec::{
    IcebergMergeMetadataExec, UnsupportedIcebergRowScanExec,
};
use crate::physical_plan::metadata_scan_exec::IcebergMetadataScanExec;
use crate::row_level_metadata::{
    MERGE_FILE_METADATA_COLUMN, MERGE_PARTITION_SPEC_ID_COLUMN, RowLevelFileMetadata,
    RowLevelMetadataColumns, parquet_row_position_field,
};
use crate::spec::delete_index::{DeleteFileRef, EqualityDeleteFile, PositionDeleteFile};
use crate::spec::transform::Transform;
use crate::spec::types::values::{Datum, Literal};
use crate::spec::{
    DataFile, DataFileFormat, ManifestContentType, PartitionSpec, Schema, Snapshot, StructType,
};
use crate::utils::conversions::{primitive_to_scalar_default, to_scalar};
use crate::utils::get_object_store_from_session;

mod planning;
mod statistics;
pub(crate) use planning::{IcebergScanPlan, ManifestDataFile};
pub(crate) use statistics::{
    apply_branch_distinct_counts, snapshot_has_live_rows, wrap_union_with_distinct_counts,
};

/// Matches physical file columns to Iceberg schema fields by field ID.
pub fn iceberg_schema_evolution_adapter() -> Arc<dyn PhysicalExprAdapterFactory> {
    Arc::new(SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new(
        StructFieldMatching::FieldId,
    ))
}

fn identifier_constraints(schema: &Schema, rely: bool) -> Constraints {
    if !rely {
        return Constraints::default();
    }
    let identifier_ids: Vec<i32> = schema.identifier_field_ids().collect();
    if identifier_ids.is_empty() {
        return Constraints::default();
    }
    let mut indices = Vec::with_capacity(identifier_ids.len());
    for id in identifier_ids {
        let Some((idx, field)) = schema
            .fields()
            .iter()
            .enumerate()
            .find(|(_, field)| field.id == id)
        else {
            // Nested or missing identifier fields cannot be represented by
            // top-level DataFusion PrimaryKey constraints; avoid dropping any
            // component from a composite identifier.
            return Constraints::default();
        };
        if !field.required
            || !matches!(
                field.field_type.as_ref(),
                crate::spec::types::Type::Primitive(p)
                    if !matches!(
                        p,
                        crate::spec::types::PrimitiveType::Float
                            | crate::spec::types::PrimitiveType::Double
                            | crate::spec::types::PrimitiveType::Unknown
                            | crate::spec::types::PrimitiveType::Variant
                            | crate::spec::types::PrimitiveType::Geometry { .. }
                            | crate::spec::types::PrimitiveType::Geography { .. }
                    )
            )
        {
            return Constraints::default();
        }
        indices.push(idx);
    }
    indices.sort_unstable();
    indices.dedup();
    if indices.is_empty() {
        Constraints::default()
    } else {
        Constraints::new_unverified(vec![Constraint::PrimaryKey(indices)])
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ReadMetadata {
    file: bool,
    spec_id: bool,
    pos: bool,
}

impl ReadMetadata {
    fn is_empty(self) -> bool {
        !(self.file || self.spec_id || self.pos)
    }

    fn partition_fields(self) -> Vec<Arc<Field>> {
        let mut fields = vec![];
        if self.file {
            fields.push(Arc::new(Field::new("_file", DataType::Utf8, false)));
        }
        if self.spec_id {
            fields.push(Arc::new(Field::new("_spec_id", DataType::Int32, false)));
        }
        fields
    }
}

/// A fixed Iceberg read snapshot and its scan refinements.
#[derive(Debug, Clone)]
pub struct IcebergScan {
    pub(crate) row_level_options: crate::logical::row_level::IcebergRowLevelOptions,
    /// The table location (URI)
    table_uri: String,
    /// The current schema of the table
    schema: Schema,
    schema_history: Vec<Schema>,
    name_mapping: Option<crate::spec::name_mapping::NameMapping>,
    format_version: crate::spec::FormatVersion,
    /// The snapshot to read, or the inclusive end of an incremental scan.
    snapshot: Option<Snapshot>,
    /// Only append snapshots in the requested interval, indexed by snapshot ID.
    append_snapshots: Option<Arc<BTreeMap<i64, Snapshot>>>,
    /// All partition specs referenced by the table
    partition_specs: Vec<PartitionSpec>,
    /// Arrow schema for DataFusion
    arrow_schema: Arc<ArrowSchema>,
    /// Output schema exposed to DataFusion; may include MERGE metadata columns.
    output_schema: Arc<ArrowSchema>,
    /// Metadata requested by a query, independent of the row-level write scan.
    read_metadata: ReadMetadata,
    /// Optional file-path metadata column for row-level write planning.
    file_column_name: Option<String>,
    /// Optional file-local row-index metadata column for row-level write planning.
    row_index_column_name: Option<String>,
    /// Candidate-file selection only; never a row filter on the rewrite input.
    candidate_file_predicate: Option<Expr>,
    /// Whether to use the metadata-as-data read path (lazy manifest scanning)
    metadata_as_data_read: bool,
    /// Preserve physical file reads when expressions require input-file provenance.
    input_file_metadata_required: bool,
    /// Table constraints exposed to the planner when `identifier-fields.rely` is enabled.
    constraints: Constraints,
    /// Table statistics files (Puffin) from table metadata.
    statistics_files: Vec<crate::spec::StatisticsFile>,
    /// Partition statistics files from table metadata.
    partition_statistics_files: Vec<crate::spec::PartitionStatisticsFile>,
    /// Snapshot history indexed by snapshot ID for ancestor Puffin fallback and drift checks.
    snapshots: Arc<HashMap<i64, Snapshot>>,
}

impl IcebergScan {
    pub(crate) fn with_input_file_metadata_required(mut self) -> Self {
        self.input_file_metadata_required = true;
        self
    }

    pub(crate) fn input_file_metadata_required(&self) -> bool {
        self.input_file_metadata_required
    }

    pub(crate) fn metadata_aggregate_enabled(&self) -> bool {
        !self.metadata_as_data_read
            && self.read_metadata.is_empty()
            && self.file_column_name.is_none()
            && self.row_index_column_name.is_none()
            && self.candidate_file_predicate.is_none()
    }

    pub(crate) fn exact_statistics(&self, planned: &IcebergScanPlan) -> Option<Statistics> {
        if planned.limit.is_some()
            || planned
                .tasks
                .iter()
                .any(|task| !task.deletes.is_empty() || !task.residual.is_empty())
        {
            return None;
        }
        Some(self.aggregate_statistics(planned.tasks.iter().map(|task| &task.data_file)))
    }

    fn statistic_scalar(
        &self,
        data_file: &DataFile,
        field_id: i32,
        datum: &Datum,
    ) -> Option<ScalarValue> {
        let field = self.schema.field_by_id(field_id)?;
        // Iceberg bounds exclude NaNs. They cannot prove a floating column is
        // constant unless the file explicitly records that there are no NaNs.
        if matches!(
            field.field_type.as_ref(),
            crate::spec::types::Type::Primitive(
                crate::spec::types::PrimitiveType::Float
                    | crate::spec::types::PrimitiveType::Double
            )
        ) && data_file.nan_value_counts().get(&field_id) != Some(&0)
        {
            return None;
        }
        to_scalar(
            &Literal::Primitive(datum.literal.clone()),
            field.field_type.as_ref(),
        )
        .inspect_err(|error| {
            log::debug!(
                "Ignoring Iceberg statistic for field ID {field_id} because it cannot be converted: {error}"
            );
        })
        .ok()
    }

    /// Create a new Iceberg table scan
    pub fn new(
        table_uri: impl ToString,
        schema: Schema,
        snapshot: Snapshot,
        partition_specs: Vec<PartitionSpec>,
        _default_spec_id: i32,
    ) -> Result<Self> {
        let table_uri_str = table_uri.to_string();
        log::trace!("Creating table scan for: {}", table_uri_str);

        let arrow_schema = iceberg_schema_to_arrow(&schema).map_err(|e| {
            log::trace!("Failed to convert schema to Arrow: {:?}", e);
            e
        })?;
        let arrow_schema = Arc::new(arrow_schema);

        log::trace!(
            "Converted schema to Arrow with {} fields",
            arrow_schema.fields().len()
        );

        let snapshots = Arc::new(HashMap::from([(snapshot.snapshot_id(), snapshot.clone())]));

        Ok(Self {
            row_level_options: Default::default(),
            table_uri: table_uri_str,
            schema_history: vec![schema.clone()],
            name_mapping: None,
            format_version: crate::spec::FormatVersion::V2,
            schema,
            snapshot: Some(snapshot),
            append_snapshots: None,
            input_file_metadata_required: false,
            partition_specs,
            output_schema: arrow_schema.clone(),
            arrow_schema,
            read_metadata: ReadMetadata::default(),
            file_column_name: None,
            row_index_column_name: None,
            candidate_file_predicate: None,
            metadata_as_data_read: false,
            constraints: Constraints::default(),
            statistics_files: Vec::new(),
            partition_statistics_files: Vec::new(),
            snapshots,
        })
    }

    /// Create a scan for an Iceberg table that has metadata but no current
    /// snapshot yet, such as a table created by plain `CREATE TABLE`.
    pub fn new_empty(
        table_uri: impl ToString,
        schema: Schema,
        partition_specs: Vec<PartitionSpec>,
        _default_spec_id: i32,
    ) -> Result<Self> {
        let table_uri_str = table_uri.to_string();
        log::trace!("Creating empty table scan for: {}", table_uri_str);

        let arrow_schema = iceberg_schema_to_arrow(&schema).map_err(|e| {
            log::trace!("Failed to convert schema to Arrow: {:?}", e);
            e
        })?;
        let arrow_schema = Arc::new(arrow_schema);

        Ok(Self {
            row_level_options: Default::default(),
            table_uri: table_uri_str,
            schema_history: vec![schema.clone()],
            name_mapping: None,
            format_version: crate::spec::FormatVersion::V2,
            schema,
            snapshot: None,
            append_snapshots: None,
            input_file_metadata_required: false,
            partition_specs,
            output_schema: arrow_schema.clone(),
            arrow_schema,
            read_metadata: ReadMetadata::default(),
            file_column_name: None,
            row_index_column_name: None,
            candidate_file_predicate: None,
            metadata_as_data_read: false,
            constraints: Constraints::default(),
            statistics_files: Vec::new(),
            partition_statistics_files: Vec::new(),
            snapshots: Arc::new(HashMap::new()),
        })
    }

    /// Set whether to use the metadata-as-data read path.
    pub fn with_metadata_as_data_read(mut self, enabled: bool) -> Self {
        self.metadata_as_data_read = enabled;
        self
    }

    /// Expose Iceberg identifier fields as planner primary-key constraints when enabled.
    pub fn with_identifier_fields_rely(mut self, rely: bool) -> Self {
        self.constraints = identifier_constraints(&self.schema, rely);
        self
    }

    /// Planner constraints derived from Iceberg identifier fields when relied upon.
    pub fn constraints(&self) -> Option<&Constraints> {
        (!self.constraints.is_empty()).then_some(&self.constraints)
    }

    pub(crate) fn set_table_metadata(
        &mut self,
        metadata: &crate::spec::TableMetadata,
    ) -> Result<()> {
        self.schema_history = metadata.schemas.clone();
        self.format_version = metadata.format_version;
        self.row_level_options = metadata.into();
        self.statistics_files = metadata.statistics.clone();
        self.partition_statistics_files = metadata.partition_statistics.clone();
        self.snapshots = if metadata.statistics.is_empty() {
            Arc::default()
        } else {
            Arc::new(
                metadata
                    .snapshots
                    .iter()
                    .map(|s| (s.snapshot_id(), s.clone()))
                    .collect(),
            )
        };
        self.name_mapping = metadata
            .properties
            .get(crate::spec::name_mapping::DEFAULT_SCHEMA_NAME_MAPPING)
            .map(|value| serde_json::from_str(value))
            .transpose()
            .map_err(|error| {
                datafusion::common::DataFusionError::Plan(format!(
                    "Invalid Iceberg name mapping: {error}"
                ))
            })?;
        if let Some(mapping) = &self.name_mapping {
            self.arrow_schema = Arc::new(crate::datasource::type_converter::apply_name_mapping(
                &self.arrow_schema,
                mapping,
            )?);
            self.output_schema = self.arrow_schema.clone();
        }
        Ok(())
    }

    fn prune_read_metadata(
        &self,
        projection: Option<&Vec<usize>>,
    ) -> Result<Option<(Self, Vec<usize>)>> {
        if self.read_metadata.is_empty() {
            return Ok(None);
        }
        let Some(proj) = projection else {
            return Ok(None);
        };
        let data_len = self.arrow_schema.fields().len();
        let mut pruned = ReadMetadata::default();
        for &idx in proj {
            if idx >= data_len {
                match self.output_schema.field(idx).name().as_str() {
                    "_file" => pruned.file = true,
                    "_spec_id" => pruned.spec_id = true,
                    "_pos" => pruned.pos = true,
                    _ => {}
                }
            }
        }
        if pruned == self.read_metadata {
            return Ok(None);
        }
        let mut scan = self.clone();
        scan.read_metadata = pruned;
        scan.rebuild_output_schema()?;
        let mut remapped = Vec::with_capacity(proj.len());
        for &idx in proj {
            if idx < data_len {
                remapped.push(idx);
            } else {
                let name = self.output_schema.field(idx).name();
                remapped.push(scan.output_schema.index_of(name)?);
            }
        }
        Ok(Some((scan, remapped)))
    }

    pub(crate) fn with_read_metadata(
        &self,
        requested: &dyn Fn(&str, Option<&str>) -> bool,
    ) -> Result<Option<Self>> {
        let metadata = ReadMetadata {
            file: requested("_file", None),
            spec_id: requested("_spec_id", None),
            pos: requested("_pos", None),
        };
        if metadata.is_empty() {
            return Ok(None);
        }
        let mut scan = self.clone();
        scan.read_metadata = metadata;
        scan.metadata_as_data_read = false;
        scan.rebuild_output_schema()?;
        Ok(Some(scan))
    }

    pub fn file_column_name(&self) -> Option<&str> {
        self.file_column_name.as_deref()
    }

    pub fn row_index_column_name(&self) -> Option<&str> {
        self.row_index_column_name.as_deref()
    }

    pub fn with_file_column(mut self, name: &str) -> Result<Self> {
        self.file_column_name = Some(name.to_string());
        self.constraints = Constraints::default();
        self.rebuild_output_schema()?;
        Ok(self)
    }

    pub fn with_row_index_column(mut self, name: &str) -> Result<Self> {
        self.row_index_column_name = Some(name.to_string());
        self.constraints = Constraints::default();
        self.rebuild_output_schema()?;
        Ok(self)
    }

    pub(crate) fn has_row_lineage(&self) -> bool {
        self.format_version == crate::spec::FormatVersion::V3
    }

    fn rebuild_output_schema(&mut self) -> Result<()> {
        if !self.read_metadata.is_empty() {
            let mut fields = self.arrow_schema.fields().to_vec();
            fields.extend(self.read_metadata.partition_fields());
            if self.read_metadata.pos {
                fields.push(Arc::new(Field::new("_pos", DataType::Int64, false)));
            }
            self.output_schema = Arc::new(ArrowSchema::new_with_metadata(
                fields,
                self.arrow_schema.metadata().clone(),
            ));
            return Ok(());
        }
        let metadata_columns = RowLevelMetadataColumns::new(
            self.file_column_name.as_deref(),
            self.row_index_column_name.as_deref(),
        );
        let metadata_columns = if self.file_column_name.is_some() {
            metadata_columns.with_delete_file_metadata()
        } else {
            metadata_columns
        };
        let data_schema = if self.has_row_lineage() && self.file_column_name.is_some() {
            crate::row_lineage::append_lineage_fields(self.arrow_schema.as_ref())?
        } else {
            self.arrow_schema.as_ref().clone()
        };
        self.output_schema = Arc::new(metadata_columns.append_to_schema(&data_schema)?);
        Ok(())
    }

    /// Get the table URI
    pub fn table_uri(&self) -> &str {
        &self.table_uri
    }

    /// Get the Iceberg schema
    pub fn iceberg_schema(&self) -> &Schema {
        &self.schema
    }

    pub(super) fn partition_specs(&self) -> &[PartitionSpec] {
        &self.partition_specs
    }

    /// Get the current snapshot
    pub fn current_snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.as_ref()
    }

    pub(crate) fn select_candidate_files(mut self, predicate: Expr) -> Self {
        self.candidate_file_predicate = Some(predicate);
        self
    }

    pub(crate) async fn metadata_delete_paths(
        &self,
        session: &dyn Session,
        predicate: &Expr,
    ) -> Result<Option<Vec<String>>> {
        if self.snapshot.is_none() {
            return Ok(Some(Vec::new()));
        }
        let table_url = Url::parse(&self.table_uri)
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))?;
        let object_store = get_object_store_from_session(session, &table_url)?;
        let store_ctx =
            StoreContext::new(object_store, &table_url)?.with_session_cache(session, &table_url);
        let concurrency = usize::from(session.config().options().execution.meta_fetch_concurrency);
        let manifests = self.load_manifest_list(&store_ctx).await?;
        let files = self
            .load_data_files_with_seq(&[], &store_ctx, &manifests, concurrency)
            .await?;
        let selected = crate::datasource::copy_on_write::select_copy_on_write_files(
            predicate,
            &self.schema,
            &self.partition_specs,
            files,
        );
        Ok(selected.all_rows_match.then(|| {
            selected
                .candidates
                .into_iter()
                .map(|file| file.data_file.file_path)
                .collect()
        }))
    }

    pub(crate) async fn predicate_overwrite_paths(
        &self,
        session: &dyn Session,
        condition: &Expr,
    ) -> Result<(Vec<String>, crate::operations::conflict::OverwriteFilter)> {
        let df_schema = Arc::new(self.arrow_schema.as_ref().clone().to_dfschema()?);
        let context = SimplifyContextBuilder::default()
            .with_schema(Arc::clone(&df_schema))
            .with_config_options(Arc::new(session.config_options().clone()))
            .with_query_execution_start_time(session.execution_props().query_execution_start_time)
            .build();
        let simplifier = ExprSimplifier::new(context).with_max_cycles(10);
        let coerced = simplifier.coerce(condition.clone(), &df_schema)?;
        let simplified = simplify_overwrite_expr(&simplifier, coerced)?;
        let data_type = simplified.get_type(&df_schema)?;
        if !matches!(data_type, DataType::Boolean | DataType::Null) {
            return plan_err!(
                "Iceberg predicate overwrite condition must evaluate to boolean, got {data_type}"
            );
        }
        let predicate = Predicate::new(&self.schema, &simplified);
        if !predicate.supported()
            || matches!(predicate, Predicate::Constant(None))
            || expr_contains_disallowed_null_literal(&simplified)
        {
            return plan_err!(
                "Cannot convert overwrite condition to Iceberg predicate: {simplified}"
            );
        }
        let overwrite_filter = crate::operations::conflict::OverwriteFilter::new(predicate.clone());

        if self.snapshot.is_none() {
            return Ok((Vec::new(), overwrite_filter));
        }

        let table_url = Url::parse(&self.table_uri)
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))?;
        let object_store = get_object_store_from_session(session, &table_url)?;
        let store_ctx =
            StoreContext::new(object_store, &table_url)?.with_session_cache(session, &table_url);
        let concurrency = usize::from(session.config().options().execution.meta_fetch_concurrency);
        let manifest_list = self.load_manifest_list(&store_ctx).await?;
        let specs_by_id: HashMap<i32, &PartitionSpec> = self
            .partition_specs
            .iter()
            .map(|spec| (spec.spec_id(), spec))
            .collect();
        let files = self
            .load_data_files_with_seq(&[simplified], &store_ctx, &manifest_list, concurrency)
            .await?
            .into_iter()
            .map(|file| file.data_file);
        let mut paths = Vec::new();
        for file in files {
            let spec = specs_by_id.get(&file.partition_spec_id).copied();
            if !predicate.file(&file, spec).may_match() {
                continue;
            }
            if !predicate.file_all_match(&file, spec) {
                return plan_err!(
                    "Cannot delete file where some, but not all, rows match overwrite filter: {}",
                    file.file_path
                );
            }
            paths.push(file.file_path);
        }
        paths.sort();
        paths.dedup();
        Ok((paths, overwrite_filter))
    }

    fn projected_arrow_schema(&self, projection: Option<&Vec<usize>>) -> Result<Arc<ArrowSchema>> {
        match projection {
            Some(projection) => {
                let fields = projection
                    .iter()
                    .map(|idx| self.output_schema.field(*idx).clone())
                    .collect::<Vec<_>>();
                Ok(Arc::new(ArrowSchema::new(fields)))
            }
            None => Ok(self.output_schema.clone()),
        }
    }

    /// Each data file is paired with the ID of the snapshot that added it.
    pub(super) fn create_partitioned_files(
        &self,
        store_ctx: &StoreContext,
        data_files: Vec<(DataFile, i64)>,
    ) -> Result<Vec<PartitionedFile>> {
        let mut partitioned_files = Vec::new();

        for (data_file, added_snapshot_id) in data_files {
            let raw_path = data_file.file_path();
            let file_path = store_ctx.resolve_to_absolute_path(raw_path)?;
            log::trace!("Processing data file: {}", file_path);

            log::trace!("Final ObjectPath: {}", file_path);

            let object_meta = ObjectMeta {
                location: file_path,
                last_modified: data_file_last_modified(Some(added_snapshot_id)),
                size: data_file.file_size_in_bytes(),
                e_tag: None,
                version: None,
            };

            // Convert partition values to ScalarValues
            let partition_values = if !self.read_metadata.is_empty() {
                let mut values = Vec::new();
                if self.read_metadata.file {
                    values.push(ScalarValue::Utf8(Some(data_file.file_path.clone())));
                }
                if self.read_metadata.spec_id {
                    values.push(ScalarValue::Int32(Some(data_file.partition_spec_id)));
                }
                values
            } else {
                data_file
                    .partition()
                    .iter()
                    .map(|literal_opt| match literal_opt {
                        Some(Literal::Primitive(prim)) => primitive_to_scalar_default(prim),
                        Some(other) => {
                            log::warn!(
                                "Unexpected non-primitive partition literal {:?}, treating as NULL",
                                other
                            );
                            ScalarValue::Null
                        }
                        None => ScalarValue::Null,
                    })
                    .collect()
            };

            let mut partitioned_file = PartitionedFile {
                object_meta,
                partition_values,
                range: None,
                statistics: Some(Arc::new({
                    let mut statistics = self.create_file_statistics(&data_file);
                    // Physical expression propagation cannot prove that casts preserve
                    // extrema or null counts. Exact aggregation uses the source facts.
                    statistics.column_statistics = statistics
                        .column_statistics
                        .into_iter()
                        .map(ColumnStatistics::to_inexact)
                        .collect();
                    statistics
                })),
                ordering: None,
                extensions: Default::default(),
                metadata_size_hint: None,
                table_reference: None,
                arrow_schema: None,
            };
            partitioned_file
                .extensions
                .insert(IdentityPartitionDefaults::from_file(
                    &data_file,
                    &self.partition_specs,
                    &self.schema,
                )?);
            partitioned_file
                .extensions
                .insert(sail_common_datafusion::scan::ImmutableParquetFile);

            partitioned_files.push(partitioned_file);
        }

        Ok(partitioned_files)
    }

    fn deletion_vector_snapshot(&self) -> Option<i64> {
        (self.format_version == crate::spec::FormatVersion::V3)
            .then(|| {
                self.snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.snapshot_id())
            })
            .flatten()
    }

    fn create_merge_partitioned_files(
        &self,
        store_ctx: &StoreContext,
        data_files: Vec<(DataFile, i64)>,
        partition_types: &HashMap<i32, StructType>,
    ) -> Result<Vec<PartitionedFile>> {
        let file_metadata = data_files
            .iter()
            .map(|(file, _)| {
                Ok((
                    file.file_path.clone(),
                    file.partition_spec_id,
                    RowLevelFileMetadata::encode(
                        file,
                        partition_types.get(&file.partition_spec_id),
                        self.deletion_vector_snapshot(),
                        &[],
                    )?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut partitioned_files = self.create_partitioned_files(store_ctx, data_files)?;
        for (partitioned_file, (file_path, partition_spec_id, partition_json)) in
            partitioned_files.iter_mut().zip(file_metadata)
        {
            partitioned_file.partition_values = vec![
                ScalarValue::Utf8(Some(file_path)),
                ScalarValue::Int32(Some(partition_spec_id)),
                ScalarValue::Utf8(Some(partition_json)),
            ];
        }
        Ok(partitioned_files)
    }

    /// Create file groups from partitioned files
    pub(super) fn create_file_groups(
        &self,
        partitioned_files: Vec<PartitionedFile>,
    ) -> Vec<FileGroup> {
        // Group files by partition values
        let mut file_groups: HashMap<Vec<ScalarValue>, Vec<PartitionedFile>> = HashMap::new();

        for file in partitioned_files {
            file_groups
                .entry(file.partition_values.clone())
                .or_default()
                .push(file);
        }

        file_groups.into_values().map(FileGroup::from).collect()
    }

    /// Compute the object-store URL for this table, to be passed to
    /// `FileScanConfigBuilder`.
    pub(super) fn object_store_url(&self) -> Result<ObjectStoreUrl> {
        let table_url = Url::parse(&self.table_uri)
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        ObjectStoreUrl::parse(&table_url[..url::Position::BeforePath])
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))
    }

    pub(super) fn equality_scan(&self, deletes: &[DeleteFileRef]) -> Result<Self> {
        let mut read_scan = self.clone();
        read_scan.schema = crate::equality_schema::equality_read_schema(
            &self.schema,
            &self.schema_history,
            deletes
                .iter()
                .flat_map(|delete| delete.data_file.equality_ids.iter().copied()),
        )?;
        let schema = iceberg_schema_to_arrow(&read_scan.schema)?;
        read_scan.arrow_schema = Arc::new(match &self.name_mapping {
            Some(mapping) => {
                crate::datasource::type_converter::apply_name_mapping(&schema, mapping)?
            }
            None => schema,
        });
        read_scan.rebuild_output_schema()?;
        Ok(read_scan)
    }

    pub(super) fn project_scan_schema(
        &self,
        input: Arc<dyn ExecutionPlan>,
        target: &Arc<ArrowSchema>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        if &schema == target {
            return Ok(input);
        }
        let expressions = target
            .fields()
            .iter()
            .map(|field| {
                let index = schema.index_of(field.name())?;
                let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
                let column = if schema.field(index).data_type() == field.data_type()
                    && schema.field(index).is_nullable() == field.is_nullable()
                {
                    column
                } else {
                    Arc::new(SchemaEvolutionCastColumnExpr::new_with_matching(
                        column,
                        schema.fields()[index].clone(),
                        field.clone(),
                        None,
                        StructFieldMatching::FieldId,
                    ))
                };
                Ok((column, field.name().clone()))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
    }

    fn nan_free(&self, files: &[DataFile]) -> bool {
        self.arrow_schema
            .flattened_fields()
            .iter()
            .filter(|field| field.data_type().is_floating())
            .all(|field| {
                iceberg_field_id(field).ok().flatten().is_some_and(|id| {
                    files
                        .iter()
                        .all(|file| file.nan_value_counts.get(&id) == Some(&0))
                })
            })
    }

    pub(super) fn build_parquet_source(
        &self,
        session: &dyn Session,
        nan_free: bool,
        reader_factory: Arc<dyn ParquetFileReaderFactory>,
    ) -> Arc<dyn datafusion::datasource::physical_plan::FileSource> {
        let parquet_options = crate::datasource::parquet::parquet_options(
            &self.arrow_schema,
            nan_free,
            session.config_options().execution.parquet.clone(),
        );
        let schema = TableSchema::builder(self.arrow_schema.clone());
        let schema = schema.with_table_partition_cols(self.read_metadata.partition_fields());
        let schema = if self.read_metadata.pos {
            schema.with_virtual_columns(vec![Arc::new(
                Field::new("_pos", DataType::Int64, false).with_extension_type(RowNumber),
            )])
        } else if self.file_column_name.is_some() {
            schema.with_virtual_columns(vec![parquet_row_position_field(&self.arrow_schema)])
        } else {
            schema
        };
        Arc::new(
            with_parquet_options(ParquetSource::new(schema.build()), parquet_options)
                .with_parquet_file_reader_factory(reader_factory),
        )
    }

    fn build_merge_parquet_source(
        &self,
        session: &dyn Session,
        file_column_name: &str,
        reader_factory: Arc<dyn ParquetFileReaderFactory>,
    ) -> Arc<dyn datafusion::datasource::physical_plan::FileSource> {
        let parquet_options = crate::datasource::parquet::parquet_options(
            &self.arrow_schema,
            false,
            session.config_options().execution.parquet.clone(),
        );
        let table_schema = TableSchema::builder(self.arrow_schema.clone())
            .with_table_partition_cols(vec![
                Arc::new(Field::new(file_column_name, DataType::Utf8, false)),
                Arc::new(Field::new(
                    MERGE_PARTITION_SPEC_ID_COLUMN,
                    DataType::Int32,
                    false,
                )),
                Arc::new(Field::new(
                    MERGE_FILE_METADATA_COLUMN,
                    DataType::Utf8,
                    false,
                )),
            ])
            .with_virtual_columns(vec![parquet_row_position_field(&self.output_schema)])
            .build();
        Arc::new(
            with_parquet_options(ParquetSource::new(table_schema), parquet_options)
                .with_parquet_file_reader_factory(reader_factory),
        )
    }

    fn expanded_projection(
        &self,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
    ) -> Option<Vec<usize>> {
        if let Some(used) = projection {
            let mut cols: Vec<usize> = used.clone();
            if let Some(expr) = conjunction(filters.iter().cloned()) {
                for c in expr.column_refs() {
                    if let Ok(idx) = self.arrow_schema.index_of(c.name.as_str())
                        && !cols.contains(&idx)
                    {
                        cols.push(idx);
                    }
                }
            }
            Some(cols)
        } else {
            None
        }
    }

    /// Aggregate table-level statistics from a list of Iceberg data files
    fn aggregate_statistics<'a>(
        &self,
        data_files: impl IntoIterator<Item = &'a DataFile>,
    ) -> Statistics {
        let statistics = data_files
            .into_iter()
            .map(|file| self.create_file_statistics(file))
            .collect::<Vec<_>>();
        sail_common_datafusion::statistics::aggregate_statistics(&self.arrow_schema, &statistics)
    }

    /// Create file statistics from Iceberg data file metadata
    fn create_file_statistics(&self, data_file: &DataFile) -> Statistics {
        let num_rows = Precision::Exact(data_file.record_count() as usize);
        let total_byte_size = Precision::Exact(data_file.file_size_in_bytes() as usize);

        // Create column statistics from Iceberg metadata
        let column_statistics = self
            .arrow_schema
            .fields()
            .iter()
            .map(|field| {
                let Some(field_id) = iceberg_field_id(field).unwrap_or_default() else {
                    return ColumnStatistics::new_unknown();
                };

                if let Some(spec) = self
                    .partition_specs
                    .iter()
                    .find(|spec| spec.spec_id() == data_file.partition_spec_id)
                    && let Some(index) = spec.fields().iter().position(|partition| {
                        partition.source_id == field_id
                            && partition.transform == Transform::Identity
                    })
                    && let Some(value) = data_file.partition.get(index)
                    && let Some(source) = self.schema.field_by_id(field_id)
                {
                    let scalar = match value {
                        Some(value) => to_scalar(value, &source.field_type).ok(),
                        None => ScalarValue::try_new_null(field.data_type()).ok(),
                    };
                    if let Some(scalar) = scalar {
                        return ColumnStatistics {
                            null_count: Precision::Exact(if scalar.is_null() {
                                data_file.record_count() as usize
                            } else {
                                0
                            }),
                            min_value: if matches!(scalar, ScalarValue::Float32(Some(value)) if value.is_nan()) || matches!(scalar, ScalarValue::Float64(Some(value)) if value.is_nan()) { Precision::Absent } else { Precision::Exact(scalar.clone()) },
                            max_value: if matches!(scalar, ScalarValue::Float32(Some(value)) if value.is_nan()) || matches!(scalar, ScalarValue::Float64(Some(value)) if value.is_nan()) { Precision::Absent } else { Precision::Exact(scalar) },
                            // A missing size does not make the column unknown: a file either
                            // does not store it or stores one value for every row, whichever
                            // of the two or a metrics mode of `none` is behind it, so reading
                            // the column does not send the scan back to the size of the whole
                            // file. Only the output of the column is left to count.
                            byte_size: Precision::Inexact(
                                Self::column_output_size(
                                    field,
                                    data_file.record_count(),
                                    data_file.column_sizes(),
                                )
                                .unwrap_or_else(|| {
                                    Self::offsets_size(data_file.record_count())
                                }) as usize,
                            ),
                            ..ColumnStatistics::new_unknown()
                        };
                    }
                }

                let null_count = data_file
                    .null_value_counts()
                    .get(&field_id)
                    .map(|&count| Precision::Exact(count as usize))
                    .unwrap_or(Precision::Absent);

                let distinct_count = Precision::Absent;

                let min_value = data_file
                    .lower_bounds()
                    .get(&field_id)
                    .and_then(|datum| self.statistic_scalar(data_file, field_id, datum))
                    .map(Self::bound_precision)
                    .unwrap_or(Precision::Absent);

                let max_value = data_file
                    .upper_bounds()
                    .get(&field_id)
                    .and_then(|datum| self.statistic_scalar(data_file, field_id, datum))
                    .map(Self::bound_precision)
                    .unwrap_or(Precision::Absent);

                let byte_size = Self::column_output_size(
                    field,
                    data_file.record_count(),
                    data_file.column_sizes(),
                )
                .map(|size| Precision::Inexact(size as usize))
                .unwrap_or(Precision::Absent);

                ColumnStatistics {
                    null_count,
                    max_value,
                    min_value,
                    distinct_count,
                    sum_value: Precision::Absent,
                    byte_size,
                }
            })
            .collect();

        Statistics {
            num_rows,
            total_byte_size,
            column_statistics,
        }
    }

    /// Estimated size of `field` in the output of the scan, which is what `JoinSelection`
    /// compares when it picks the side of a hash join to build.
    ///
    /// A fixed-width value has a known size whatever the file compressed it to, and a
    /// highly compressible column would otherwise look far smaller than the rows it
    /// produces. For any other type the manifest only has the compressed bytes, so the
    /// estimate is those bytes plus the offset that each row takes at the least.
    fn column_output_size(
        field: &Field,
        rows: u64,
        column_sizes: &HashMap<i32, u64>,
    ) -> Option<u64> {
        if let Some(width) = field.data_type().primitive_width() {
            return Some(rows.saturating_mul(width as u64));
        }
        if let DataType::Struct(fields) = field.data_type() {
            return fields.iter().try_fold(0u64, |total, child| {
                Self::column_output_size(child, rows, column_sizes)
                    .map(|size| total.saturating_add(size))
            });
        }
        Self::column_byte_size(column_sizes, field)
            .map(|size| size.saturating_add(Self::offsets_size(rows)))
    }

    /// Size of the 32-bit offsets of a variable-width array with `rows` rows.
    fn offsets_size(rows: u64) -> u64 {
        rows.saturating_mul(size_of::<i32>() as u64)
    }

    /// On-disk size of `field` according to the manifest's `column_sizes`.
    ///
    /// Iceberg records a size per leaf column, so a nested field is the sum over its
    /// leaves unless the field itself has an entry. The sizes are compressed bytes,
    /// the same unit as `file_size_in_bytes`.
    fn column_byte_size(column_sizes: &HashMap<i32, u64>, field: &Field) -> Option<u64> {
        if let Some(field_id) = iceberg_field_id(field).unwrap_or_default()
            && let Some(size) = column_sizes.get(&field_id)
        {
            return Some(*size);
        }
        let children: &[_] = match field.data_type() {
            DataType::Struct(fields) => fields,
            DataType::List(field)
            | DataType::ListView(field)
            | DataType::LargeList(field)
            | DataType::LargeListView(field)
            | DataType::FixedSizeList(field, _)
            | DataType::Map(field, _) => std::slice::from_ref(field),
            _ => return None,
        };
        children.iter().try_fold(0u64, |total, child| {
            Self::column_byte_size(column_sizes, child).map(|size| total.saturating_add(size))
        })
    }

    /// Size of the columns a projected scan reads, or `None` when the scan reads every
    /// column, which is the whole file including its overhead, or when the manifest does
    /// not record all of them.
    ///
    /// DataFusion projects column statistics but derives `total_byte_size` from the
    /// fixed widths of the projected schema, keeping the input value whenever one of
    /// the projected types has no fixed width. A wide table read through a narrow
    /// projection is therefore still sized as the whole file, and `JoinSelection`
    /// compares the hash join sides by that size.
    pub(crate) fn projected_byte_size(
        statistics: &Statistics,
        projection: Option<&Vec<usize>>,
    ) -> Option<usize> {
        let projection = projection?;
        if projection.len() >= statistics.column_statistics.len() {
            return None;
        }
        projection.iter().try_fold(0usize, |total, index| {
            statistics
                .column_statistics
                .get(*index)?
                .byte_size
                .get_value()
                .map(|size| total.saturating_add(*size))
        })
    }

    fn constant_projection_scan(
        &self,
        files: &[DataFile],
        projection: Option<&Vec<usize>>,
        limit: Option<usize>,
        table_stats: &Statistics,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let projection = projection
            .cloned()
            .unwrap_or_else(|| (0..self.arrow_schema.fields().len()).collect());
        let mut scans = Vec::with_capacity(files.len());
        for file in files {
            let statistics = self.create_file_statistics(file);
            let Some(values) = projection
                .iter()
                .map(|index| {
                    let column = &statistics.column_statistics[*index];
                    if column.null_count == Precision::Exact(file.record_count as usize) {
                        return ScalarValue::try_new_null(
                            self.arrow_schema.field(*index).data_type(),
                        )
                        .ok();
                    }
                    if column.null_count == Precision::Exact(0)
                        && let (Precision::Exact(lower), Precision::Exact(upper)) =
                            (&column.min_value, &column.max_value)
                        && lower == upper
                    {
                        return Some(lower.clone());
                    }
                    None
                })
                .collect::<Option<Vec<_>>>()
            else {
                return Ok(None);
            };
            let Ok(end) = i64::try_from(file.record_count) else {
                return Ok(None);
            };
            let source: Arc<dyn ExecutionPlan> =
                Arc::new(sail_physical_plan::range::RangeExec::try_new(
                    sail_logical_plan::range::Range {
                        start: 0,
                        end,
                        step: 1,
                    },
                    1,
                    Arc::new(ArrowSchema::empty()),
                    vec![],
                )?);
            let expressions = projection
                .iter()
                .zip(values.iter().cloned())
                .map(|(index, value)| {
                    (
                        datafusion::physical_expr::expressions::lit(value),
                        self.arrow_schema.field(*index).name().clone(),
                    )
                })
                .collect::<Vec<_>>();
            scans.push((
                values,
                Arc::new(ProjectionExec::try_new(expressions, source)?) as Arc<dyn ExecutionPlan>,
            ));
        }
        scans.sort_by(|(left, _), (right, _)| {
            left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal)
        });
        let mut scans = scans.into_iter().map(|(_, scan)| scan).collect::<Vec<_>>();
        let scan = if scans.len() == 1 {
            scans.remove(0)
        } else {
            UnionExec::try_new(scans)?
        };
        let scan = match limit {
            Some(limit) => Arc::new(GlobalLimitExec::new(scan, 0, Some(limit))),
            None => scan,
        };
        let distinct_counts = projection
            .iter()
            .map(|&idx| {
                table_stats
                    .column_statistics
                    .get(idx)
                    .map_or(Precision::Absent, |col| col.distinct_count.to_inexact())
            })
            .collect();
        Ok(Some(Arc::new(
            IcebergMetadataScanExec::new(scan).with_distinct_counts(distinct_counts),
        )))
    }

    fn clear_null_bounds(stats: &mut Statistics) {
        for col in &mut stats.column_statistics {
            if col.min_value.get_value().is_some_and(ScalarValue::is_null)
                || col.max_value.get_value().is_some_and(ScalarValue::is_null)
            {
                col.min_value = Precision::Absent;
                col.max_value = Precision::Absent;
            }
        }
    }

    fn pad_statistics_to_schema(mut stats: Statistics, target_len: usize) -> Statistics {
        if stats.column_statistics.len() < target_len {
            stats
                .column_statistics
                .resize_with(target_len, ColumnStatistics::new_unknown);
        }
        stats
    }

    fn bound_precision(value: ScalarValue) -> Precision<ScalarValue> {
        // Bounds from older files may be truncated regardless of the current metrics mode.
        if matches!(
            value.data_type(),
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        ) {
            Precision::Inexact(value)
        } else {
            Precision::Exact(value)
        }
    }
}

impl IcebergScan {
    pub fn schema(&self) -> Arc<ArrowSchema> {
        self.output_schema.clone()
    }

    pub(crate) async fn create_physical_plan(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
        prepared: Option<Arc<IcebergScanPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        log::trace!("Starting scan for table: {}", self.table_uri);

        for (index, field) in self.arrow_schema.fields().iter().enumerate() {
            if matches!(field.name().as_str(), "_file" | "_pos" | "_spec_id")
                && projection.is_none_or(|columns| columns.contains(&index))
            {
                return plan_err!(
                    "Table column names conflict with names reserved for Iceberg metadata columns: [{}]",
                    field.name()
                );
            }
        }

        let Some(_snapshot) = self.snapshot.as_ref() else {
            return Ok(Arc::new(EmptyExec::new(
                self.projected_arrow_schema(projection)?,
            )));
        };

        if self.file_column_name.is_some() || self.row_index_column_name.is_some() {
            return self
                .scan_with_merge_metadata(session, projection, filters, limit)
                .await;
        }

        if let Some((pruned_scan, remapped_projection)) = self.prune_read_metadata(projection)? {
            return Box::pin(pruned_scan.create_physical_plan(
                session,
                Some(&remapped_projection),
                filters,
                limit,
                prepared,
            ))
            .await;
        }

        // The streaming manifest path does not carry partition tuples. Use the
        // manifest-aware scan when missing columns may need identity constants.
        if self.metadata_as_data_read
            && !self.partition_specs.iter().any(|spec| {
                spec.fields()
                    .iter()
                    .any(|field| field.transform == Transform::Identity)
            })
        {
            return self
                .scan_metadata_as_data(session, projection, filters, limit)
                .await;
        }

        let table_url = Url::parse(&self.table_uri)
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        let base_store = get_object_store_from_session(session, &table_url)?;
        let store_ctx = StoreContext::new(base_store.clone(), &table_url)?;
        log::trace!("Got object store");

        let planned = match prepared {
            Some(planned) if planned.matches(filters, limit) => planned,
            _ => Arc::new(self.plan_files(session, filters, limit).await?),
        };
        if planned.tasks.is_empty() {
            return Ok(Arc::new(EmptyExec::new(
                self.projected_arrow_schema(projection)?,
            )));
        }
        let (_, parquet_pushdown_filters) = self.separate_filters(&planned.residual_filters());
        let mut clean_parquet = Vec::new();
        let mut clean_avro = Vec::new();
        let mut dirty_units = Vec::new();
        let mut all_data_files = Vec::new();
        for task in &planned.tasks {
            let file = task.data_file.clone();
            all_data_files.push(file.clone());
            if task.deletes.is_empty() {
                let id = task.added_snapshot_id;
                match file.file_format {
                    DataFileFormat::Parquet => clean_parquet.push((file, id)),
                    DataFileFormat::Avro if !self.read_metadata.is_empty() => {
                        return plan_err!(
                            "Iceberg metadata columns on Avro files are not supported"
                        );
                    }
                    DataFileFormat::Avro => clean_avro.push((file, id)),
                    format => {
                        return plan_err!("Unsupported Iceberg data file format: {format:?}");
                    }
                }
            } else {
                if file.file_format != DataFileFormat::Parquet {
                    return plan_err!(
                        "Row-level operations on imported Avro/ORC files are not supported"
                    );
                }
                dirty_units.push((
                    file,
                    task.added_snapshot_id,
                    task.deletes.positional.clone(),
                    task.deletes.equality.clone(),
                ));
            }
        }
        statistics::sort_by_data_file_deterministic(&mut dirty_units, |(file, ..)| file);
        let mut table_stats = self.aggregate_statistics(&all_data_files);
        let planner_stats = self.load_planner_stats(session, &store_ctx, filters).await;
        self.apply_planner_distinct_counts(&mut table_stats, &planner_stats, &all_data_files);
        table_stats.column_statistics = table_stats
            .column_statistics
            .into_iter()
            .map(ColumnStatistics::to_inexact)
            .collect();

        // Object-store URL shared by all branches.
        let object_store_url = self.object_store_url()?;

        if self.read_metadata.is_empty()
            && !self.input_file_metadata_required
            && dirty_units.is_empty()
            && parquet_pushdown_filters.is_empty()
            && let Some(scan) =
                self.constant_projection_scan(&all_data_files, projection, limit, &table_stats)?
        {
            return Ok(scan);
        }
        let reader_factory: Arc<dyn ParquetFileReaderFactory> = Arc::new(
            ScopedParquetFileReaderFactory::new(
                session.runtime_env().object_store(&object_store_url)?,
                &object_store_url,
                session,
                session
                    .runtime_env()
                    .cache_manager
                    .get_file_metadata_cache(),
            )
            .with_immutable_files(true),
        );

        if dirty_units.is_empty() && clean_avro.is_empty() {
            // Fast path: no deletes apply. Emit the single-DataSourceExec plan that
            // is identical to the pre-delete-integration behavior.
            let nan_free = self.nan_free(&all_data_files);
            let partitioned_files = self.create_partitioned_files(&store_ctx, clean_parquet)?;
            let file_groups = self.create_file_groups(partitioned_files);
            let parquet_source = self.build_parquet_source(session, nan_free, reader_factory);
            let expanded_projection =
                self.expanded_projection(projection, &parquet_pushdown_filters);
            if let Some(byte_size) =
                Self::projected_byte_size(&table_stats, expanded_projection.as_ref())
            {
                table_stats.total_byte_size = Precision::Inexact(byte_size);
            }
            let table_stats = Self::pad_statistics_to_schema(
                table_stats,
                parquet_source.table_schema().table_schema().fields().len(),
            );
            let file_scan_config = FileScanConfigBuilder::new(object_store_url, parquet_source)
                .with_file_groups(if file_groups.is_empty() {
                    vec![FileGroup::from(vec![])]
                } else {
                    file_groups
                })
                .with_statistics(table_stats)
                .with_projection_indices(expanded_projection)?
                .with_limit(if parquet_pushdown_filters.is_empty() {
                    limit
                } else {
                    None
                })
                .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
                .build();
            let mut plan = create_data_scan(session, file_scan_config).await?;
            if let Some(predicate) = conjunction(parquet_pushdown_filters.clone()) {
                let schema = plan.schema().to_dfschema()?;
                let predicate = simplify_expr(session, &schema, predicate)?;
                plan = Arc::new(FilterExec::try_new(predicate, plan)?);
            }
            if let Some(projection) = projection {
                let target = self.projected_arrow_schema(Some(projection))?;
                plan = self.project_scan_schema(plan, &target)?;
            }
            if let Some(limit) = limit {
                plan = Arc::new(GlobalLimitExec::new(plan, 0, Some(limit)));
            }
            return Ok(plan);
        }

        // Apply filters, projection, and limit above all branches to preserve
        // the original row positions in files with positional deletes.
        let mut branch_stats_list: Vec<Statistics> = Vec::new();
        let mut preview_stats_list: Vec<Statistics> = Vec::new();
        let mut clean_branch_specs: Vec<(DataFileFormat, Vec<(DataFile, i64)>)> = Vec::new();
        for (format, files) in [
            (DataFileFormat::Parquet, clean_parquet),
            (DataFileFormat::Avro, clean_avro),
        ] {
            if files.is_empty() {
                continue;
            }
            let file_stats: Vec<Statistics> = files
                .iter()
                .map(|(file, _)| self.create_file_statistics(file))
                .collect();
            let mut stats = sail_common_datafusion::statistics::aggregate_statistics(
                &self.arrow_schema,
                &file_stats,
            );
            stats.column_statistics = stats
                .column_statistics
                .into_iter()
                .map(ColumnStatistics::to_inexact)
                .collect();
            Self::clear_null_bounds(&mut stats);
            preview_stats_list.push(stats.clone());
            branch_stats_list.push(stats);
            clean_branch_specs.push((format, files));
        }

        let covered_ratios = planner_stats
            .partition_stats
            .as_ref()
            .filter(|_| !dirty_units.is_empty())
            .map(|summary| self.covered_file_live_ratios(summary, &planned))
            .unwrap_or_default();
        let mut prepared_dirty_units = Vec::with_capacity(dirty_units.len());
        for (df, added_snapshot_id, pos_deletes, eq_deletes) in dirty_units {
            let pos_delete_files: Vec<PositionDeleteFile> = pos_deletes
                .iter()
                .map(|delete| PositionDeleteFile::try_from(&delete.data_file))
                .collect::<Result<_>>()?;
            let eq_delete_files: Vec<EqualityDeleteFile> = eq_deletes
                .iter()
                .map(|delete| EqualityDeleteFile::try_from(&delete.data_file))
                .collect::<Result<_>>()?;
            let estimated_live_ratio = covered_ratios.get(df.file_path()).copied().or_else(|| {
                planner_stats
                    .partition_stats
                    .as_ref()
                    .and_then(|ps| self.partition_live_ratio_for_file(ps, &df))
            });
            let mut stats = self.create_file_statistics(&df);
            stats.column_statistics = stats
                .column_statistics
                .into_iter()
                .map(ColumnStatistics::to_inexact)
                .collect();
            Self::clear_null_bounds(&mut stats);
            let mut preview = stats.clone();
            if let Some(raw_rows) = preview.num_rows.get_value().copied() {
                let est_rows = IcebergDeleteApplyExec::estimate_live_rows(
                    raw_rows,
                    &pos_delete_files,
                    &eq_delete_files,
                    estimated_live_ratio,
                );
                preview.num_rows = Precision::Inexact(est_rows);
                for col in &mut preview.column_statistics {
                    if let Some(nulls) = col.null_count.get_value().copied() {
                        let est_nulls = IcebergDeleteApplyExec::estimate_live_null_count(
                            nulls, raw_rows, est_rows,
                        );
                        col.null_count = Precision::Inexact(est_nulls);
                    }
                }
            }
            preview_stats_list.push(preview);
            branch_stats_list.push(stats);
            prepared_dirty_units.push((
                df,
                added_snapshot_id,
                pos_delete_files,
                eq_deletes,
                eq_delete_files,
                estimated_live_ratio,
            ));
        }

        let mut union_target = table_stats.clone();
        for (col_idx, col) in union_target.column_statistics.iter_mut().enumerate() {
            if let Some(&ndv) = col.distinct_count.get_value() {
                let total_live_non_null =
                    preview_stats_list.iter().try_fold(0usize, |acc, branch| {
                        let rows = branch.num_rows.get_value().copied()?;
                        let non_null = match branch
                            .column_statistics
                            .get(col_idx)
                            .and_then(|c| c.null_count.get_value().copied())
                        {
                            Some(nulls) => rows.saturating_sub(nulls),
                            None => rows,
                        };
                        Some(acc.saturating_add(non_null))
                    });
                if let Some(cap) = total_live_non_null {
                    col.distinct_count = Precision::Inexact(ndv.min(cap));
                }
            }
        }
        apply_branch_distinct_counts(&mut branch_stats_list, &union_target);
        // Narrow identity-partition distinct counts on clean branches to the partitions
        // actually present in each clean branch rather than the whole table.
        for ((_, files), branch_stats) in clean_branch_specs.iter().zip(&mut branch_stats_list) {
            if branch_stats
                .column_statistics
                .iter()
                .all(|col| col.distinct_count.get_value().is_none())
            {
                continue;
            }
            let clean_id_ndv =
                self.surviving_identity_partition_distinct_counts(files.iter().map(|(f, _)| f));
            for (col_idx, field) in self.arrow_schema.fields().iter().enumerate() {
                let Some(field_id) = iceberg_field_id(field)? else {
                    continue;
                };
                if let Some(&clean_ndv) = clean_id_ndv.get(&field_id)
                    && let Some(col_stats) = branch_stats.column_statistics.get_mut(col_idx)
                    && let Some(&cur_ndv) = col_stats.distinct_count.get_value()
                {
                    col_stats.distinct_count = Precision::Inexact(cur_ndv.min(clean_ndv));
                }
            }
        }
        let mut branch_stats_iter = branch_stats_list.into_iter();

        let mut branches = Vec::new();
        for (format, files) in clean_branch_specs {
            let source = if format == DataFileFormat::Parquet {
                self.build_parquet_source(session, false, Arc::clone(&reader_factory))
            } else {
                Arc::new(super::imported_source::IcebergImportedFileSource::new(
                    TableSchema::from(self.arrow_schema.clone()),
                ))
            };
            let branch_stats = Self::pad_statistics_to_schema(
                branch_stats_iter
                    .next()
                    .unwrap_or_else(|| Statistics::new_unknown(&self.arrow_schema)),
                source.table_schema().table_schema().fields().len(),
            );
            let files = self.create_partitioned_files(&store_ctx, files)?;
            let config = FileScanConfigBuilder::new(object_store_url.clone(), source)
                .with_file_groups(self.create_file_groups(files))
                .with_statistics(branch_stats)
                .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
                .build();
            branches.push(create_data_scan(session, config).await?);
        }

        // One branch per file with applicable deletes.
        for (
            df,
            added_snapshot_id,
            pos_delete_files,
            eq_deletes,
            eq_delete_files,
            estimated_live_ratio,
        ) in prepared_dirty_units
        {
            let delete_scan = self.equality_scan(&eq_deletes)?;
            let mut branch_stats = branch_stats_iter
                .next()
                .unwrap_or_else(|| Statistics::new_unknown(&self.arrow_schema));
            // Align column statistics to `delete_scan`'s schema when historical equality keys
            // add columns not present in `self.arrow_schema`.
            if delete_scan.arrow_schema.fields().len() != self.arrow_schema.fields().len() {
                let mut aligned = delete_scan.create_file_statistics(&df);
                aligned.num_rows = branch_stats.num_rows;
                aligned.total_byte_size = branch_stats.total_byte_size;
                aligned.column_statistics = aligned
                    .column_statistics
                    .into_iter()
                    .map(ColumnStatistics::to_inexact)
                    .collect();
                Self::clear_null_bounds(&mut aligned);
                for (dst_idx, field) in delete_scan.arrow_schema.fields().iter().enumerate() {
                    if let Ok(src_idx) = self.arrow_schema.index_of(field.name())
                        && let Some(src_col) = branch_stats.column_statistics.get(src_idx)
                    {
                        aligned.column_statistics[dst_idx].distinct_count = src_col.distinct_count;
                    }
                }
                branch_stats = aligned;
            }
            let partitioned = delete_scan
                .create_partitioned_files(&store_ctx, vec![(df.clone(), added_snapshot_id)])?;
            // Single-file, single-partition scan — preserves row order for positional deletes.
            let parquet_source =
                delete_scan.build_parquet_source(session, false, Arc::clone(&reader_factory));
            let branch_stats = Self::pad_statistics_to_schema(
                branch_stats,
                parquet_source.table_schema().table_schema().fields().len(),
            );
            let file_scan_config =
                FileScanConfigBuilder::new(object_store_url.clone(), parquet_source)
                    .with_file_groups(vec![FileGroup::from(partitioned)])
                    .with_statistics(branch_stats)
                    // Position deletes require the original file order and absolute offsets.
                    .with_output_partitioning(Some(Partitioning::UnknownPartitioning(1)))
                    .with_preserve_order(true)
                    .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
                    .build();
            let data_scan: Arc<dyn ExecutionPlan> =
                create_data_scan(session, file_scan_config).await?;
            let data_file_raw_path = df.file_path().to_string();
            // Wrap with DeleteApply.
            let apply: Arc<dyn ExecutionPlan> = Arc::new(
                IcebergDeleteApplyExec::new(
                    data_scan,
                    data_file_raw_path,
                    pos_delete_files,
                    eq_delete_files,
                    self.table_uri.clone(),
                    delete_scan.schema.clone(),
                )
                .with_estimated_live_ratio(estimated_live_ratio),
            );
            branches.push(self.project_scan_schema(apply, &self.output_schema)?);
        }

        let multi_branch = branches.len() > 1;
        let unioned = UnionExec::try_new(branches)?;
        let unioned = if multi_branch {
            wrap_union_with_distinct_counts(unioned, &union_target)
        } else {
            unioned
        };

        // Apply predicate above (covers both clean & dirty branches).
        let after_filter: Arc<dyn ExecutionPlan> = if !parquet_pushdown_filters.is_empty() {
            let df_schema = self.arrow_schema.clone().to_dfschema()?;
            let pushdown_expr = conjunction(parquet_pushdown_filters.clone()).ok_or_else(|| {
                datafusion::common::DataFusionError::Internal(
                    "conjunction over non-empty filters returned None".to_string(),
                )
            })?;
            let simplified = simplify_expr(session, &df_schema, pushdown_expr)?;
            Arc::new(FilterExec::try_new(simplified, unioned)?)
        } else {
            unioned
        };

        // Apply projection above.
        let after_projection: Arc<dyn ExecutionPlan> = if let Some(proj) = projection {
            let projected_schema = self.output_schema.clone();
            let proj_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = proj
                .iter()
                .map(|&idx| {
                    let field = projected_schema.field(idx);
                    let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
                    (col, field.name().to_string())
                })
                .collect();
            Arc::new(ProjectionExec::try_new(proj_exprs, after_filter)?)
        } else {
            after_filter
        };

        // Apply limit above (may over-scan; correctness is preserved because
        // GlobalLimitExec stops streaming once the row count is reached).
        let final_plan: Arc<dyn ExecutionPlan> = if let Some(lim) = limit {
            Arc::new(GlobalLimitExec::new(after_projection, 0, Some(lim)))
        } else {
            after_projection
        };

        Ok(final_plan)
    }

    pub fn supports_filters_pushdown(
        &self,
        filter: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        if self.file_column_name.is_some() || self.row_index_column_name.is_some() {
            return Ok(vec![TableProviderFilterPushDown::Unsupported; filter.len()]);
        }
        if !self.read_metadata.is_empty() {
            return Ok(filter
                .iter()
                .map(|e| {
                    if e.column_refs()
                        .iter()
                        .any(|col| self.arrow_schema.index_of(col.name.as_str()).is_err())
                    {
                        TableProviderFilterPushDown::Unsupported
                    } else {
                        self.classify_pushdown_for_expr(e)
                    }
                })
                .collect());
        }
        if self.metadata_as_data_read
            && !self.partition_specs.iter().any(|spec| {
                spec.fields()
                    .iter()
                    .any(|field| field.transform == Transform::Identity)
            })
        {
            return Ok(vec![TableProviderFilterPushDown::Inexact; filter.len()]);
        }
        Ok(filter
            .iter()
            .map(|e| self.classify_pushdown_for_expr(e))
            .collect())
    }
}

impl IcebergScan {
    async fn scan_with_merge_metadata(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        log::trace!("Starting merge-metadata scan for table: {}", self.table_uri);

        let Some(_snapshot) = self.snapshot.as_ref() else {
            return Ok(Arc::new(EmptyExec::new(
                self.projected_arrow_schema(projection)?,
            )));
        };

        let table_url = Url::parse(&self.table_uri)
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        let base_store = get_object_store_from_session(session, &table_url)?;
        let store_ctx = StoreContext::new(base_store.clone(), &table_url)?;

        let planned = self.plan_files(session, filters, limit).await?;
        let (_, parquet_pushdown_filters) = self.separate_filters(filters);
        if planned.tasks.is_empty() {
            return Ok(Arc::new(EmptyExec::new(
                self.projected_arrow_schema(projection)?,
            )));
        }
        let object_store_url = self.object_store_url()?;
        let file_column_name = self.file_column_name.as_ref().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal(
                "Iceberg merge metadata scan requires a file column".to_string(),
            )
        })?;
        let mut clean_files = Vec::new();
        let mut file_lineage = HashMap::new();
        let mut dirty_units = Vec::new();

        // Push column pruning into row-level Parquet scans so merge-on-read DELETE and
        // selective MERGE/UPDATE scans decode only predicate, equality-delete, and metadata
        // columns instead of every column of a wide table.
        let union_indices: Vec<usize> = match projection {
            Some(proj) => {
                let mut indices = Vec::with_capacity(proj.len());
                for &idx in proj {
                    if !indices.contains(&idx) {
                        indices.push(idx);
                    }
                }
                if let Some(expr) = conjunction(parquet_pushdown_filters.iter().cloned()) {
                    for col_ref in expr.column_refs() {
                        if let Ok(idx) = self.output_schema.index_of(col_ref.name.as_str())
                            && !indices.contains(&idx)
                        {
                            indices.push(idx);
                        }
                    }
                }
                indices
            }
            None => (0..self.output_schema.fields().len()).collect(),
        };
        let union_schema = if projection.is_some() {
            Arc::new(self.output_schema.project(&union_indices)?)
        } else {
            self.output_schema.clone()
        };
        let needs_lineage = self.has_row_lineage()
            && crate::row_lineage::LINEAGE_COLUMNS
                .iter()
                .any(|name| union_schema.index_of(name).is_ok());

        for task in planned.tasks {
            match task.data_file.file_format {
                DataFileFormat::Avro | DataFileFormat::Orc => {
                    return Ok(Arc::new(UnsupportedIcebergRowScanExec::new(
                        self.projected_arrow_schema(projection)?,
                    )));
                }
                DataFileFormat::Puffin => {
                    return plan_err!("Unsupported Iceberg data file format: Puffin");
                }
                DataFileFormat::Parquet => {}
            }
            if task.deletes.is_empty() {
                if needs_lineage {
                    file_lineage.insert(
                        task.data_file.file_path.clone(),
                        crate::row_lineage::RowLineage {
                            first_row_id: task.data_file.first_row_id,
                            data_sequence_number: task.data_sequence_number,
                        },
                    );
                }
                clean_files.push((task.data_file, task.added_snapshot_id));
            } else {
                dirty_units.push(task);
            }
        }

        let reader_factory: Arc<dyn ParquetFileReaderFactory> = Arc::new(
            ScopedParquetFileReaderFactory::new(
                session.runtime_env().object_store(&object_store_url)?,
                &object_store_url,
                session,
                session
                    .runtime_env()
                    .cache_manager
                    .get_file_metadata_cache(),
            )
            .with_immutable_files(true),
        );
        let mut branches: Vec<Arc<dyn ExecutionPlan>> =
            Vec::with_capacity(dirty_units.len() + usize::from(!clean_files.is_empty()));

        let mut partition_types = HashMap::new();
        if self.format_version == crate::spec::FormatVersion::V2 {
            for spec in &self.partition_specs {
                let ty = spec
                    .partition_type(&self.schema)
                    .map_err(datafusion_common::DataFusionError::Plan)?;
                partition_types.insert(spec.spec_id(), ty);
            }
        }
        if !clean_files.is_empty() {
            let partitioned_files =
                self.create_merge_partitioned_files(&store_ctx, clean_files, &partition_types)?;
            let file_groups = partitioned_files
                .into_iter()
                .map(|file| FileGroup::from(vec![file]))
                .collect::<Vec<_>>();
            let mut delete_scan = self.clone();
            if needs_lineage {
                delete_scan.arrow_schema = Arc::new(crate::row_lineage::append_lineage_fields(
                    &self.arrow_schema,
                )?);
            }
            let parquet_source = delete_scan.build_merge_parquet_source(
                session,
                file_column_name.as_str(),
                Arc::clone(&reader_factory),
            );
            let clean_table_schema = parquet_source.table_schema().table_schema();
            let clean_scan_projection = projection.map(|_| {
                clean_table_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, field)| {
                        union_schema.index_of(field.name()).is_ok()
                            || field.name() == file_column_name
                            || field.name() == MERGE_PARTITION_SPEC_ID_COLUMN
                            || field.name() == MERGE_FILE_METADATA_COLUMN
                            || field.try_extension_type::<RowNumber>().is_ok()
                    })
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>()
            });
            let clean_scan_projection =
                clean_scan_projection.filter(|cols| cols.len() < clean_table_schema.fields().len());
            let output_partitioning = Partitioning::UnknownPartitioning(file_groups.len());
            let file_scan_config =
                FileScanConfigBuilder::new(object_store_url.clone(), parquet_source)
                    .with_file_groups(file_groups)
                    .with_projection_indices(clean_scan_projection)?
                    // Keep whole files together for delete routing and per-file metadata.
                    // These flags also make create_data_scan skip eager footer reads, allowing
                    // the planner to discard this scan for a metadata-only delete.
                    // Eager footer reads can fail on missing or inaccessible files before the planner
                    // can choose a metadata-only delete.
                    // WARNING: Do not change these flags to allow eager footer reads; metadata-only
                    // deletes will fail when data files are unavailable.
                    .with_output_partitioning(Some(output_partitioning))
                    .with_preserve_order(true)
                    .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
                    .build();
            let data_scan = create_data_scan(session, file_scan_config).await?;
            let with_metadata: Arc<dyn ExecutionPlan> =
                Arc::new(IcebergMergeMetadataExec::try_new_partitioned_files(
                    data_scan,
                    file_column_name.clone(),
                    self.row_index_column_name.clone(),
                    file_lineage,
                )?);
            if dirty_units.is_empty() {
                branches.push(with_metadata);
            } else {
                branches.push(self.project_scan_schema(with_metadata, &union_schema)?);
            }
        }

        for task in dirty_units {
            let df = task.data_file;
            let positional_deletes = task.deletes.positional;
            let equality_deletes = task.deletes.equality;
            let mut delete_scan = self.equality_scan(&equality_deletes)?;
            let row_lineage = needs_lineage.then_some(crate::row_lineage::RowLineage {
                first_row_id: df.first_row_id,
                data_sequence_number: task.data_sequence_number,
            });
            if row_lineage.is_some() {
                delete_scan.arrow_schema = Arc::new(crate::row_lineage::append_lineage_fields(
                    &delete_scan.arrow_schema,
                )?);
            }
            let partitioned = delete_scan
                .create_partitioned_files(&store_ctx, vec![(df.clone(), task.added_snapshot_id)])?;
            let parquet_source =
                delete_scan.build_parquet_source(session, false, Arc::clone(&reader_factory));
            let dirty_table_schema = parquet_source.table_schema().table_schema();
            let dirty_scan_projection = projection.map(|_| {
                let equality_root_names: std::collections::HashSet<String> = equality_deletes
                    .iter()
                    .flat_map(|delete| delete.data_file.equality_ids.iter().copied())
                    .filter_map(|field_id| {
                        crate::equality_schema::equality_field_path(
                            delete_scan.schema.as_struct().fields(),
                            field_id,
                        )
                        .and_then(|path| path.first().map(|field| field.name.clone()))
                    })
                    .collect();
                dirty_table_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, field)| {
                        union_schema.index_of(field.name()).is_ok()
                            || equality_root_names.contains(field.name())
                            || field.try_extension_type::<RowNumber>().is_ok()
                    })
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>()
            });
            let dirty_scan_projection =
                dirty_scan_projection.filter(|cols| cols.len() < dirty_table_schema.fields().len());
            let file_scan_config =
                FileScanConfigBuilder::new(object_store_url.clone(), parquet_source)
                    .with_file_groups(vec![FileGroup::from(partitioned)])
                    .with_projection_indices(dirty_scan_projection)?
                    // Preserve file order and absolute row positions for existing deletes and MERGE.
                    // These flags also make create_data_scan skip eager footer reads, allowing
                    // the planner to discard this scan for a metadata-only delete.
                    // Eager footer reads can fail on missing or inaccessible files before the planner
                    // can choose a metadata-only delete.
                    // WARNING: Do not change these flags to allow eager footer reads; metadata-only
                    // deletes will fail when data files are unavailable.
                    .with_output_partitioning(Some(Partitioning::UnknownPartitioning(1)))
                    .with_preserve_order(true)
                    .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
                    .build();
            let data_scan: Arc<dyn ExecutionPlan> =
                create_data_scan(session, file_scan_config).await?;
            let with_metadata: Arc<dyn ExecutionPlan> =
                Arc::new(IcebergMergeMetadataExec::try_new(
                    data_scan,
                    df.file_path.clone(),
                    df.partition_spec_id,
                    RowLevelFileMetadata::encode(
                        &df,
                        partition_types.get(&df.partition_spec_id),
                        self.deletion_vector_snapshot(),
                        &positional_deletes,
                    )?,
                    self.file_column_name.clone(),
                    self.row_index_column_name.clone(),
                    row_lineage,
                )?);

            let apply: Arc<dyn ExecutionPlan> = Arc::new(IcebergDeleteApplyExec::new(
                with_metadata,
                df.file_path.clone(),
                positional_deletes
                    .iter()
                    .map(|delete| PositionDeleteFile::try_from(&delete.data_file))
                    .collect::<Result<_>>()?,
                equality_deletes
                    .iter()
                    .map(|delete| EqualityDeleteFile::try_from(&delete.data_file))
                    .collect::<Result<_>>()?,
                self.table_uri.clone(),
                delete_scan.schema.clone(),
            ));
            branches.push(self.project_scan_schema(apply, &union_schema)?);
        }

        let unioned: Arc<dyn ExecutionPlan> = if branches.len() == 1 {
            branches.into_iter().next().ok_or_else(|| {
                datafusion::common::DataFusionError::Internal(
                    "unreachable: branches.len() == 1 but next() returned None".to_string(),
                )
            })?
        } else {
            UnionExec::try_new(branches)?
        };

        let after_filter: Arc<dyn ExecutionPlan> = if !parquet_pushdown_filters.is_empty() {
            let df_schema = unioned.schema().to_dfschema()?;
            let pushdown_expr = conjunction(parquet_pushdown_filters.clone()).ok_or_else(|| {
                datafusion::common::DataFusionError::Internal(
                    "conjunction over non-empty filters returned None".to_string(),
                )
            })?;
            let simplified = simplify_expr(session, &df_schema, pushdown_expr)?;
            Arc::new(FilterExec::try_new(simplified, unioned)?)
        } else {
            unioned
        };

        let after_projection: Arc<dyn ExecutionPlan> = if let Some(proj) = projection {
            let input_schema = after_filter.schema();
            let already_projected = proj.len() == input_schema.fields().len()
                && proj.iter().enumerate().all(|(pos, &idx)| {
                    input_schema.field(pos).name() == self.output_schema.field(idx).name()
                });
            if already_projected {
                after_filter
            } else {
                let proj_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = proj
                    .iter()
                    .map(|&idx| {
                        let field = self.output_schema.field(idx);
                        let local_idx = input_schema.index_of(field.name()).map_err(|_| {
                            datafusion::common::DataFusionError::Internal(format!(
                                "Missing projected column '{}' in merge scan",
                                field.name()
                            ))
                        })?;
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(field.name(), local_idx));
                        Ok((col, field.name().to_string()))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Arc::new(ProjectionExec::try_new(proj_exprs, after_filter)?)
            }
        } else {
            after_filter
        };

        let final_plan: Arc<dyn ExecutionPlan> = if let Some(lim) = limit {
            Arc::new(GlobalLimitExec::new(after_projection, 0, Some(lim)))
        } else {
            after_projection
        };

        log::trace!(
            "Built merge-metadata scan for snapshot {}",
            _snapshot.snapshot_id()
        );
        Ok(final_plan)
    }

    fn classify_pushdown_for_expr(&self, expr: &Expr) -> TableProviderFilterPushDown {
        if Predicate::new(&self.schema, expr).supported() {
            TableProviderFilterPushDown::Exact
        } else {
            TableProviderFilterPushDown::Inexact
        }
    }

    fn separate_filters(&self, filters: &[Expr]) -> (Vec<Expr>, Vec<Expr>) {
        (
            filters.to_vec(),
            filters
                .iter()
                .filter(|filter| {
                    self.classify_pushdown_for_expr(filter) == TableProviderFilterPushDown::Exact
                })
                .cloned()
                .collect(),
        )
    }

    /// Metadata-as-data scan path: defers manifest scanning to the physical plan.
    /// Instead of eagerly loading file metadata on the driver, an `IcebergManifestScanExec`
    /// node produces file metadata that feeds through `IcebergDiscoveryExec` (tagging) and
    /// into `IcebergScanByDataFilesExec` which dynamically opens data files via a
    /// streaming `try_unfold` loop.
    ///
    /// Physical plan pipeline:
    /// ```text
    /// IcebergManifestScanExec (lazy manifest reading → file metadata stream)
    ///   ↓
    /// IcebergDiscoveryExec (annotate stream with partition_scan flag)
    ///   ↓
    /// IcebergScanByDataFilesExec (consume file paths → format-specific scan)
    ///   ↓
    /// Data output (actual table rows)
    /// ```
    async fn scan_metadata_as_data(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        log::trace!(
            "Using metadata-as-data scan path for table: {}",
            self.table_uri
        );

        let table_url = Url::parse(&self.table_uri)
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        let base_store = get_object_store_from_session(session, &table_url)?;
        let store_ctx = StoreContext::new(base_store, &table_url)?;
        let manifest_list = self.load_manifest_list(&store_ctx).await?;
        if manifest_list
            .entries()
            .iter()
            .any(|mf| mf.content == ManifestContentType::Deletes)
        {
            let mut read_scan = self.clone();
            read_scan.metadata_as_data_read = false;
            return Box::pin(
                read_scan.create_physical_plan(session, projection, filters, limit, None),
            )
            .await;
        }

        let snapshot = self.snapshot.as_ref().ok_or_else(|| {
            datafusion::common::DataFusionError::Plan(
                "Iceberg table has no current snapshot".to_string(),
            )
        })?;
        let manifest_scan: Arc<dyn ExecutionPlan> = Arc::new(IcebergManifestScanExec::new(
            self.table_uri.clone(),
            snapshot.clone(),
            ManifestPruning {
                predicate: Predicate::conjunction(&self.schema, filters),
                limit: limit.filter(|_| filters.is_empty()),
                floating_field_ids: self
                    .arrow_schema
                    .flattened_fields()
                    .iter()
                    .filter(|field| field.data_type().is_floating())
                    .map(|field| iceberg_field_id(field).ok().flatten())
                    .collect(),
                specs: self.partition_specs.clone(),
            },
        ));

        let discovery: Arc<dyn ExecutionPlan> = Arc::new(IcebergDiscoveryExec::new(
            manifest_scan,
            self.table_uri.clone(),
            snapshot.snapshot_id(),
            false, // full data file scan, not partition-only
        )?);

        let predicate = conjunction(filters.iter().cloned())
            .map(|predicate| {
                simplify_expr(
                    session,
                    &self.arrow_schema.clone().to_dfschema()?,
                    predicate,
                )
            })
            .transpose()?;
        let planner_stats = self.load_planner_stats(session, &store_ctx, filters).await;
        let output_stats =
            self.build_lazy_scan_statistics(projection, filters, limit, &planner_stats);
        let scan_exec: Arc<dyn ExecutionPlan> = Arc::new(
            crate::physical_plan::scan_by_data_files_exec::IcebergScanByDataFilesExec::new(
                discovery,
                self.table_uri.clone(),
                self.arrow_schema.clone(),
                projection.cloned(),
                predicate,
                if filters.is_empty() { limit } else { None },
            )?
            .with_output_statistics(output_stats),
        );

        Ok(scan_exec)
    }
}

fn is_null_literal_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Alias(alias) => is_null_literal_expr(&alias.expr),
        Expr::Cast(cast) => is_null_literal_expr(&cast.expr),
        Expr::TryCast(cast) => is_null_literal_expr(&cast.expr),
        Expr::Literal(value, _) => value.is_null(),
        _ => false,
    }
}

fn expr_contains_mixed_null_in_list(expr: &Expr) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};

    let mut found = false;
    let _ = expr.apply(|node| {
        if let Expr::InList(list) = node
            && list.list.iter().any(is_null_literal_expr)
            && list.list.iter().any(|item| !is_null_literal_expr(item))
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// Simplify an overwrite condition while keeping `IN` lists that mix null and
/// non-null items intact; otherwise DataFusion expands short lists into
/// `col = v OR col = NULL`, which is indistinguishable from an explicit
/// disallowed `col = NULL` comparison.
fn simplify_overwrite_expr(simplifier: &ExprSimplifier, expr: Expr) -> Result<Expr> {
    match expr {
        Expr::Alias(mut alias) => {
            alias.expr = Box::new(simplify_overwrite_expr(simplifier, *alias.expr)?);
            Ok(Expr::Alias(alias))
        }
        Expr::InList(mut list) => {
            list.expr = Box::new(simplify_overwrite_expr(simplifier, *list.expr)?);
            list.list = list
                .list
                .into_iter()
                .map(|item| simplify_overwrite_expr(simplifier, item))
                .collect::<Result<Vec<_>>>()?;
            if list.list.iter().any(is_null_literal_expr)
                && list.list.iter().any(|item| !is_null_literal_expr(item))
            {
                Ok(Expr::InList(list))
            } else {
                simplifier.simplify(Expr::InList(list))
            }
        }
        Expr::Not(inner) => {
            let inner = simplify_overwrite_expr(simplifier, *inner)?;
            if expr_contains_mixed_null_in_list(&inner) {
                Ok(Expr::Not(Box::new(inner)))
            } else {
                simplifier.simplify(Expr::Not(Box::new(inner)))
            }
        }
        Expr::BinaryExpr(mut binary)
            if matches!(
                binary.op,
                datafusion::logical_expr::Operator::And | datafusion::logical_expr::Operator::Or
            ) =>
        {
            binary.left = Box::new(simplify_overwrite_expr(simplifier, *binary.left)?);
            binary.right = Box::new(simplify_overwrite_expr(simplifier, *binary.right)?);
            if expr_contains_mixed_null_in_list(&binary.left)
                || expr_contains_mixed_null_in_list(&binary.right)
            {
                Ok(Expr::BinaryExpr(binary))
            } else {
                simplifier.simplify(Expr::BinaryExpr(binary))
            }
        }
        other => simplifier.simplify(other),
    }
}

fn expr_contains_disallowed_null_literal(expr: &Expr) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};

    match expr {
        Expr::Literal(value, _) => value.is_null(),
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                datafusion::logical_expr::Operator::IsDistinctFrom
                    | datafusion::logical_expr::Operator::IsNotDistinctFrom
            ) =>
        {
            let left_disallowed = !is_null_literal_expr(&binary.left)
                && expr_contains_disallowed_null_literal(&binary.left);
            let right_disallowed = !is_null_literal_expr(&binary.right)
                && expr_contains_disallowed_null_literal(&binary.right);
            left_disallowed || right_disallowed
        }
        Expr::InList(list) => {
            if expr_contains_disallowed_null_literal(&list.expr) {
                return true;
            }
            if !list.list.is_empty() && list.list.iter().all(is_null_literal_expr) {
                return true;
            }
            list.list.iter().any(|item| {
                !is_null_literal_expr(item) && expr_contains_disallowed_null_literal(item)
            })
        }
        _ => {
            let mut disallowed = false;
            let _ = expr.apply_children(|child| {
                if expr_contains_disallowed_null_literal(child) {
                    disallowed = true;
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            });
            disallowed
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;
    use crate::spec::types::{NestedField, PrimitiveLiteral, PrimitiveType, Type};

    fn statistics_fixture() -> Result<(IcebergScan, DataFile)> {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "score",
                    Type::Primitive(PrimitiveType::Double),
                )),
            ])
            .build()
            .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
        let read_scan = IcebergScan::new_empty(
            "file:///tmp/statistics/",
            schema,
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?;
        let mut file: DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA", "file_path": "data.parquet", "file_format": "PARQUET",
            "partition": [], "record_count": 2, "file_size_in_bytes": 100, "partition_spec_id": 0
        }))
        .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
        file.lower_bounds = HashMap::from([
            (1, Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(2))),
            (
                2,
                Datum::new(PrimitiveType::Double, PrimitiveLiteral::Double(2.5.into())),
            ),
        ]);
        file.upper_bounds = file.lower_bounds.clone();
        file.null_value_counts = HashMap::from([(1, 0), (2, 0)]);
        Ok((read_scan, file))
    }

    /// Serves the scan's table from an in-memory store whose single snapshot holds `files`,
    /// and returns the store so that a test can remove the metadata again.
    #[expect(clippy::expect_used)]
    async fn commit_data_files(
        scan: &mut IcebergScan,
        context: &datafusion::prelude::SessionContext,
        spec: PartitionSpec,
        files: Vec<DataFile>,
    ) -> Result<StoreContext> {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;

        use crate::spec::manifest::{ManifestMetadata, ManifestWriterBuilder};
        use crate::spec::manifest_list::ManifestListWriter;
        use crate::spec::snapshots::{Operation, SnapshotBuilder, Summary};
        use crate::spec::{FormatVersion, ManifestContentType};

        let table_url = Url::parse(scan.table_uri()).expect("table URL");
        let store = Arc::new(object_store::memory::InMemory::new());
        context.register_object_store(&table_url, store.clone());
        let store_context = StoreContext::new(store, &table_url)?;
        let mut writer = ManifestWriterBuilder::new(
            Some(1),
            None,
            ManifestMetadata::new(
                Arc::new(scan.schema.clone()),
                0,
                spec,
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        )
        .build();
        for file in files {
            writer.add(file);
        }
        let bytes = writer.to_avro_bytes_v2().expect("manifest bytes");
        store_context
            .prefixed
            .put(&Path::from("manifest.avro"), bytes.into())
            .await?;
        let mut list = ManifestListWriter::new();
        list.append(
            writer
                .into_manifest_file("manifest.avro".into(), 1, 1)
                .expect("manifest file"),
        );
        let bytes = list.to_bytes(FormatVersion::V2).expect("manifest list");
        store_context
            .prefixed
            .put(&Path::from("list.avro"), bytes.into())
            .await?;
        scan.snapshot = Some(
            SnapshotBuilder::new()
                .with_snapshot_id(1)
                .with_sequence_number(1)
                .with_manifest_list("list.avro")
                .with_summary(Summary::new(Operation::Append))
                .build()
                .expect("snapshot"),
        );
        Ok(store_context)
    }

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn required_input_file_metadata_preserves_scans_and_source_refinements() -> Result<()> {
        use datafusion::arrow::array::{Float64Array, Int32Array};
        use datafusion::prelude::SessionContext;
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use parquet::arrow::ArrowWriter;
        use sail_common_datafusion::datasource::MergeCapableSource;

        use crate::logical::IcebergTableSource;

        let (mut read_scan, mut file) = statistics_fixture()?;
        assert!(!read_scan.input_file_metadata_required());
        let context = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&read_scan.arrow_schema),
            vec![
                Arc::new(Int32Array::from(vec![2, 2])),
                Arc::new(Float64Array::from(vec![2.5, 2.5])),
            ],
        )?;
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        file.file_size_in_bytes = bytes.len() as u64;
        let path = Path::from(file.file_path.as_str());
        let store = commit_data_files(
            &mut read_scan,
            &context,
            PartitionSpec::unpartitioned_spec(),
            vec![file],
        )
        .await?;
        store.prefixed.put(&path, bytes.into()).await?;
        let state = context.state();
        let planned = Arc::new(read_scan.plan_files(&state, &[], None).await?);
        let source = IcebergTableSource::new(Arc::new(read_scan)).prepare(Arc::clone(&planned));
        let marked = source.with_input_file_metadata_required();
        assert!(!source.scan().input_file_metadata_required());
        assert!(marked.scan().input_file_metadata_required());
        assert!(Arc::ptr_eq(
            &planned,
            &marked.prepared(&[], None).expect("prepared scan")
        ));
        assert!(Arc::ptr_eq(
            marked.scan(),
            marked.with_input_file_metadata_required().scan()
        ));
        assert_eq!(
            source.scan().metadata_aggregate_enabled(),
            marked.scan().metadata_aggregate_enabled()
        );
        let prepared_again = marked.prepare(Arc::clone(&planned));
        assert!(prepared_again.scan().input_file_metadata_required());
        for refined in [
            marked.with_file_column("_file")?,
            marked.with_row_index_column("_row")?,
        ] {
            assert!(
                refined
                    .downcast_ref::<IcebergTableSource>()
                    .expect("Iceberg source")
                    .scan()
                    .input_file_metadata_required()
            );
        }
        for projection in [vec![], vec![0]] {
            let ordinary = source
                .scan()
                .create_physical_plan(
                    &state,
                    Some(&projection),
                    &[],
                    None,
                    Some(Arc::clone(&planned)),
                )
                .await?;
            assert!(ordinary.is::<IcebergMetadataScanExec>());
            let required = marked
                .scan()
                .create_physical_plan(
                    &state,
                    Some(&projection),
                    &[],
                    None,
                    Some(Arc::clone(&planned)),
                )
                .await?;
            assert!(required.is::<datafusion::datasource::source::DataSourceExec>());
            assert_eq!(
                required.schema().as_ref(),
                &source.scan().schema().project(&projection)?
            );
            // Synthetic constants have non-nullable literal fields rather than file field IDs.
            let constant_schema = ArrowSchema::new(
                projection
                    .iter()
                    .map(|&index| {
                        let schema = source.scan().schema();
                        let field = schema.field(index);
                        datafusion::arrow::datatypes::Field::new(
                            field.name(),
                            field.data_type().clone(),
                            false,
                        )
                    })
                    .collect::<Vec<_>>(),
            );
            assert_eq!(ordinary.schema().as_ref(), &constant_schema);
        }
        Ok(())
    }

    #[test]
    fn partitioned_files_describe_a_data_file_the_same_way_in_every_scan() -> Result<()> {
        // The Parquet metadata cache validates entries by size and last_modified, so two scans
        // of the same data file must build identical object metadata for footers to be reused,
        // while a new file that reuses the path in a later snapshot must not match.
        let (read_scan, file) = statistics_fixture()?;
        let table_url = Url::parse(read_scan.table_uri())
            .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
        let store_ctx =
            StoreContext::new(Arc::new(object_store::memory::InMemory::new()), &table_url)?;
        let first = read_scan.create_partitioned_files(&store_ctx, vec![(file.clone(), 1)])?;
        let second = read_scan.create_partitioned_files(&store_ctx, vec![(file.clone(), 1)])?;
        let reused = read_scan.create_partitioned_files(&store_ctx, vec![(file, 2)])?;
        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1);
        assert_eq!(first[0].object_meta, second[0].object_meta);
        assert_eq!(first[0].object_meta.size, 100);
        assert_ne!(
            first[0].object_meta.last_modified,
            reused[0].object_meta.last_modified
        );
        Ok(())
    }

    #[test]
    fn floating_bounds_require_a_known_zero_nan_count() -> Result<()> {
        let (read_scan, mut file) = statistics_fixture()?;
        for nan_count in [None, Some(1), Some(0)] {
            file.nan_value_counts = nan_count.map(|count| (2, count)).into_iter().collect();
            let expected = if nan_count == Some(0) {
                Precision::Exact(ScalarValue::Float64(Some(2.5)))
            } else {
                Precision::Absent
            };
            for stats in [
                read_scan.create_file_statistics(&file),
                read_scan.aggregate_statistics(&[file.clone()]),
            ] {
                assert_eq!(stats.column_statistics[1].min_value, expected);
                assert_eq!(stats.column_statistics[1].max_value, expected);
            }
        }
        Ok(())
    }

    #[test]
    fn aggregate_statistics_require_complete_optional_metrics() -> Result<()> {
        let (read_scan, file) = statistics_fixture()?;
        let mut missing = file.clone();
        missing.lower_bounds.clear();
        missing.upper_bounds.clear();
        missing.null_value_counts.clear();
        for files in [[file.clone(), missing.clone()], [missing, file]] {
            let stats = read_scan.aggregate_statistics(&files);
            assert_eq!(stats.num_rows, Precision::Exact(4));
            for column in stats.column_statistics {
                assert_eq!(column.null_count, Precision::Absent);
                assert_eq!(column.min_value, Precision::Absent);
                assert_eq!(column.max_value, Precision::Absent);
            }
        }
        Ok(())
    }

    /// A table whose `payload` column holds nearly every byte of the file, so a
    /// projection without it reads a small fraction of the file.
    fn wide_column_fixture() -> Result<(IcebergScan, DataFile)> {
        use crate::spec::types::StructType;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "tag",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "payload",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    4,
                    "meta",
                    Type::Struct(StructType::new(vec![
                        Arc::new(NestedField::optional(
                            5,
                            "source",
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            6,
                            "version",
                            Type::Primitive(PrimitiveType::Long),
                        )),
                    ])),
                )),
            ])
            .build()
            .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
        let read_scan = IcebergScan::new_empty(
            "file:///tmp/wide-columns/",
            schema,
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?;
        let mut file: DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA", "file_path": "data.parquet", "file_format": "PARQUET",
            "partition": [], "record_count": 1000, "file_size_in_bytes": 1_024_000,
            "partition_spec_id": 0
        }))
        .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
        // Iceberg records a size per leaf column: the `meta` struct itself has none.
        file.column_sizes = HashMap::from([
            (1, 8_000),
            (2, 12_000),
            (3, 1_000_000),
            (5, 2_000),
            (6, 1_000),
        ]);
        Ok((read_scan, file))
    }

    #[test]
    fn column_statistics_estimate_the_output_of_each_column() -> Result<()> {
        let (read_scan, file) = wide_column_fixture()?;
        let statistics = read_scan.create_file_statistics(&file);
        assert_eq!(statistics.total_byte_size, Precision::Exact(1_024_000));
        assert_eq!(
            statistics
                .column_statistics
                .iter()
                .map(|column| column.byte_size)
                .collect::<Vec<_>>(),
            vec![
                Precision::Inexact(8_000),
                Precision::Inexact(16_000),
                Precision::Inexact(1_004_000),
                Precision::Inexact(14_000),
            ]
        );

        let aggregated = read_scan.aggregate_statistics(&[file.clone(), file.clone()]);
        assert_eq!(aggregated.total_byte_size, Precision::Exact(2_048_000));
        assert_eq!(
            aggregated.column_statistics[2].byte_size,
            Precision::Inexact(2_008_000)
        );

        let mut without_sizes = file;
        without_sizes.column_sizes.clear();
        let statistics = read_scan.create_file_statistics(&without_sizes);
        assert_eq!(
            statistics
                .column_statistics
                .iter()
                .map(|column| column.byte_size)
                .collect::<Vec<_>>(),
            vec![
                Precision::Inexact(8_000),
                Precision::Absent,
                Precision::Absent,
                Precision::Absent,
            ]
        );
        assert_eq!(
            IcebergScan::projected_byte_size(&statistics, Some(&vec![0])),
            Some(8_000)
        );
        assert_eq!(
            IcebergScan::projected_byte_size(&statistics, Some(&vec![0, 1])),
            None
        );
        Ok(())
    }

    #[test]
    fn a_projection_of_every_column_is_not_narrowed() -> Result<()> {
        let (read_scan, file) = wide_column_fixture()?;
        let statistics = read_scan.create_file_statistics(&file);
        assert_eq!(
            IcebergScan::projected_byte_size(&statistics, Some(&vec![0, 1, 2])),
            Some(1_028_000)
        );
        assert_eq!(
            IcebergScan::projected_byte_size(&statistics, Some(&vec![3, 2, 1, 0])),
            None
        );
        Ok(())
    }

    #[test]
    fn a_compressible_column_is_sized_by_the_rows_it_produces() -> Result<()> {
        let (read_scan, mut file) = wide_column_fixture()?;
        file.column_sizes = HashMap::from([(1, 10), (2, 5), (3, 1_000_000), (5, 1), (6, 1)]);
        let statistics = read_scan.create_file_statistics(&file);
        let size = |projection: Vec<usize>| {
            IcebergScan::projected_byte_size(&statistics, Some(&projection))
        };
        assert_eq!(size(vec![0]), Some(8_000));
        assert_eq!(size(vec![1]), Some(4_005));
        assert_eq!(size(vec![0, 1]), Some(12_005));
        assert_eq!(size(vec![3]), Some(12_001));
        Ok(())
    }

    #[test]
    fn column_byte_size_sums_the_leaves_of_nested_types() {
        use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

        let leaf = |name: &str, id: i32| {
            Field::new(name, DataType::Int64, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let list = Field::new_list("list", leaf("element", 1), true);
        let map = Field::new_map(
            "map",
            "entries",
            leaf("key", 2),
            leaf("value", 3),
            false,
            true,
        );
        let sizes = HashMap::from([(1, 10), (2, 20), (3, 30)]);

        assert_eq!(IcebergScan::column_byte_size(&sizes, &list), Some(10));
        assert_eq!(IcebergScan::column_byte_size(&sizes, &map), Some(50));
        // One leaf without a recorded size leaves the whole field unknown.
        assert_eq!(
            IcebergScan::column_byte_size(&HashMap::from([(2, 20)]), &map),
            None
        );
    }

    /// Serves one data file of `read_scan` whose manifest sizes are fractions of the
    /// real file, and returns the byte size the planned scan estimates for `projection`
    /// together with the file size the manifest reports.
    async fn planned_byte_size(
        mut read_scan: IcebergScan,
        mut file: DataFile,
        spec: PartitionSpec,
        projection: Option<&Vec<usize>>,
    ) -> Result<(Precision<usize>, u64)> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray, StructArray};
        use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
        use datafusion::prelude::SessionContext;
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use parquet::arrow::ArrowWriter;

        let rows = 1000;
        let strings = |prefix: &'static str, width: usize| {
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|row| format!("{prefix}-{row}-{}", "x".repeat(width))),
            )) as ArrayRef
        };
        let columns = read_scan
            .arrow_schema
            .fields()
            .iter()
            .map(|field| match (field.name().as_str(), field.data_type()) {
                ("id", _) => Ok(Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef),
                // The partition column has to hold one value for the whole file.
                ("tag", _) => Ok(
                    Arc::new(StringArray::from_iter_values((0..rows).map(|_| "tag"))) as ArrayRef,
                ),
                ("payload", _) => Ok(strings("payload", 200)),
                ("meta", DataType::Struct(fields)) => Ok(Arc::new(StructArray::new(
                    fields.clone(),
                    vec![
                        strings("source", 0),
                        Arc::new(Int64Array::from_iter_values(0..rows)),
                    ],
                    None,
                )) as ArrayRef),
                (name, data_type) => plan_err!("unexpected field {name} of type {data_type}"),
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(Arc::clone(&read_scan.arrow_schema), columns)?;
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;

        // The manifest numbers drive the statistics; the file itself only has to be
        // readable, because planning loads its footer.
        let file_size = bytes.len() as u64;
        file.file_size_in_bytes = file_size;
        file.column_sizes = HashMap::from([
            (1, file_size / 100),
            (2, file_size / 100),
            (3, file_size * 9 / 10),
            (5, file_size / 100),
            (6, file_size / 100),
        ]);
        let path = Path::from(file.file_path.as_str());
        let context = SessionContext::new();
        let store = commit_data_files(&mut read_scan, &context, spec, vec![file]).await?;
        store.prefixed.put(&path, bytes.into()).await?;
        let plan = read_scan
            .create_physical_plan(&context.state(), projection, &[], None, None)
            .await?;
        let statistics = StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())?;
        Ok((statistics.total_byte_size, file_size))
    }

    #[tokio::test]
    async fn projecting_a_scan_drops_the_bytes_of_the_unread_columns() -> Result<()> {
        let (read_scan, file) = wide_column_fixture()?;
        let (whole, file_size) =
            planned_byte_size(read_scan, file, PartitionSpec::unpartitioned_spec(), None).await?;
        assert_eq!(
            whole,
            Precision::Inexact(file_size as usize),
            "a scan of every column is sized as the whole file"
        );

        let (read_scan, file) = wide_column_fixture()?;
        let (whole, file_size) = planned_byte_size(
            read_scan,
            file,
            PartitionSpec::unpartitioned_spec(),
            Some(&vec![0, 1, 2, 3]),
        )
        .await?;
        assert_eq!(
            whole,
            Precision::Inexact(file_size as usize),
            "listing every column is still a scan of every column"
        );

        let (read_scan, file) = wide_column_fixture()?;
        let (narrow, file_size) = planned_byte_size(
            read_scan,
            file,
            PartitionSpec::unpartitioned_spec(),
            Some(&vec![0, 1]),
        )
        .await?;
        let expected = 12_000 + (file_size / 100) as usize;
        assert_eq!(narrow, Precision::Inexact(expected));
        assert!(
            expected * 10 < file_size as usize,
            "the narrow projection must not be sized as the whole file"
        );
        Ok(())
    }

    /// Projecting an identity partition column makes the scan rebuild its file groups
    /// around the partition defaults, which replaces the statistics.
    #[tokio::test]
    async fn projecting_a_partitioned_scan_drops_the_bytes_of_the_unread_columns() -> Result<()> {
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "tag", Transform::Identity)
            .build();
        let (mut read_scan, mut file) = wide_column_fixture()?;
        read_scan = IcebergScan::new_empty(
            read_scan.table_uri(),
            read_scan.schema.clone(),
            vec![spec.clone()],
            0,
        )?;
        file.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::String(
            "tag".to_string(),
        )))];
        let names = read_scan
            .arrow_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["id", "tag", "payload", "meta"]);

        let (narrow, file_size) =
            planned_byte_size(read_scan, file, spec, Some(&vec![0, 1])).await?;
        let expected = 12_000 + (file_size / 100) as usize;
        assert_eq!(narrow, Precision::Inexact(expected));
        assert!(
            expected * 10 < file_size as usize,
            "the narrow projection must not be sized as the whole file"
        );
        Ok(())
    }

    #[test]
    fn an_identity_partition_column_without_a_size_counts_its_offsets() -> Result<()> {
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "tag", Transform::Identity)
            .build();
        let (read_scan, mut file) = wide_column_fixture()?;
        let read_scan = IcebergScan::new_empty(
            read_scan.table_uri(),
            read_scan.schema.clone(),
            vec![spec],
            0,
        )?;
        file.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::String(
            "tag".to_string(),
        )))];
        file.column_sizes.remove(&2);
        let statistics = read_scan.create_file_statistics(&file);
        assert_eq!(
            statistics.column_statistics[1].byte_size,
            Precision::Inexact(4_000)
        );
        assert_eq!(
            IcebergScan::projected_byte_size(&statistics, Some(&vec![0, 1])),
            Some(12_000)
        );
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn ineligible_metadata_aggregates_do_not_read_manifests() -> Result<()> {
        use datafusion::functions_aggregate::expr_fn::{count, sum};
        use datafusion::logical_expr::expr::NullTreatment;
        use datafusion::logical_expr::{
            AggregateUDF, ExprFunctionExt, LogicalPlan, LogicalPlanBuilder,
        };
        use datafusion::prelude::{SessionContext, col, lit};
        use sail_common_datafusion::logical_rewriter::LogicalRewriter;
        use sail_common_datafusion::min_max::min_max_agg::Min;

        use crate::logical::{IcebergMetadataAggregateRewriter, IcebergTableSource};
        use crate::spec::snapshots::{Operation, SnapshotBuilder, Summary};

        let (mut read_scan, _) = statistics_fixture()?;
        read_scan.snapshot = Some(
            SnapshotBuilder::new()
                .with_snapshot_id(1)
                .with_sequence_number(1)
                .with_manifest_list("missing-list.avro")
                .with_summary(Summary::new(Operation::Append))
                .build()
                .expect("snapshot"),
        );
        let context = SessionContext::new();
        context.register_object_store(
            &Url::parse(read_scan.table_uri()).expect("table URL"),
            Arc::new(object_store::memory::InMemory::new()),
        );
        let state = context.state();
        assert!(read_scan.plan_files(&state, &[], None).await.is_err());
        let source = Arc::new(IcebergTableSource::new(Arc::new(read_scan.clone())));
        let input = LogicalPlanBuilder::scan("t", source, None)?.build()?;
        let mut plans = vec![];
        for (name, groups, expressions) in [
            ("grouping", vec![col("id")], vec![count(lit(1))]),
            ("unsupported function", vec![], vec![sum(col("id"))]),
            (
                "filtered aggregate",
                vec![],
                vec![count(lit(1)).filter(col("id").gt(lit(1))).build()?],
            ),
            (
                "ordered aggregate",
                vec![],
                vec![
                    AggregateUDF::from(Min::new())
                        .call(vec![col("id")])
                        .order_by(vec![col("id").sort(true, true)])
                        .build()?,
                ],
            ),
            (
                "null treatment",
                vec![],
                vec![
                    AggregateUDF::from(Min::new())
                        .call(vec![col("id")])
                        .null_treatment(NullTreatment::IgnoreNulls)
                        .build()?,
                ],
            ),
        ] {
            plans.push((
                name,
                LogicalPlanBuilder::from(input.clone())
                    .aggregate(groups, expressions)?
                    .build()?,
            ));
        }
        let mut limited = input.clone();
        let LogicalPlan::TableScan(scan) = &mut limited else {
            unreachable!("scan fixture");
        };
        scan.fetch = Some(1);
        let filtered = LogicalPlanBuilder::from(input)
            .filter(col("id").gt(lit(1)))?
            .build()?;
        for (name, input) in [("fetch", limited), ("logical filter", filtered)] {
            plans.push((
                name,
                LogicalPlanBuilder::from(input)
                    .aggregate(Vec::<Expr>::new(), vec![count(lit(1))])?
                    .build()?,
            ));
        }
        for (name, scan) in [
            (
                "lazy read",
                read_scan.clone().with_metadata_as_data_read(true),
            ),
            (
                "file metadata",
                read_scan.clone().with_file_column("_file")?,
            ),
            (
                "row metadata",
                read_scan.clone().with_row_index_column("_row")?,
            ),
            (
                "copy-on-write candidates",
                read_scan.select_candidate_files(col("id").gt(lit(1))),
            ),
        ] {
            let source = Arc::new(IcebergTableSource::new(Arc::new(scan)));
            plans.push((
                name,
                LogicalPlanBuilder::scan("t", source, None)?
                    .aggregate(Vec::<Expr>::new(), vec![count(lit(1))])?
                    .build()?,
            ));
        }
        for (name, plan) in plans {
            IcebergMetadataAggregateRewriter
                .rewrite(plan, &state)
                .await
                .map_err(|error| error.context(name))?;
        }
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn metadata_aggregate_reuses_file_plan_for_partial_and_fallback() -> Result<()> {
        use datafusion::arrow::array::{Float64Array, Int32Array};
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::functions_aggregate::expr_fn::{count, sum};
        use datafusion::logical_expr::{AggregateUDF, LogicalPlan, LogicalPlanBuilder};
        use datafusion::prelude::{SessionContext, col, lit};
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use parquet::arrow::ArrowWriter;
        use sail_common_datafusion::datasource::MergeCapableSource;
        use sail_common_datafusion::logical_rewriter::LogicalRewriter;
        use sail_common_datafusion::min_max::min_max_agg::Min;

        use crate::logical::{IcebergMetadataAggregateRewriter, IcebergTableSource};

        let (mut read_scan, mut file) = statistics_fixture()?;
        let context = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&read_scan.arrow_schema),
            vec![
                Arc::new(Int32Array::from(vec![2, 2])),
                Arc::new(Float64Array::from(vec![2.5, 2.5])),
            ],
        )?;
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        file.file_size_in_bytes = bytes.len() as u64;
        let file_path = Path::from(file.file_path.as_str());
        let store_context = commit_data_files(
            &mut read_scan,
            &context,
            PartitionSpec::unpartitioned_spec(),
            vec![file],
        )
        .await?;
        store_context.prefixed.put(&file_path, bytes.into()).await?;
        let read_scan = Arc::new(read_scan);
        let source = Arc::new(IcebergTableSource::new(Arc::clone(&read_scan)));
        let state = context.state();
        let mut rewritten_scans = vec![];
        for expressions in [
            vec![count(lit(1)), sum(col("score"))],
            vec![AggregateUDF::from(Min::new()).call(vec![col("score")])],
        ] {
            let plan = LogicalPlanBuilder::scan("t", source.clone(), None)?
                .aggregate(Vec::<Expr>::new(), expressions)?
                .build()?;
            let rewritten = IcebergMetadataAggregateRewriter
                .rewrite(plan, &state)
                .await?;
            rewritten.data.apply(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    rewritten_scans.push(scan.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        assert_eq!(rewritten_scans.len(), 2);
        let aggregate = LogicalPlanBuilder::scan("t", source, None)?
            .aggregate(
                Vec::<Expr>::new(),
                vec![AggregateUDF::from(Min::new()).call(vec![col("score")])],
            )?
            .build()?;
        let repeated = LogicalPlanBuilder::from(aggregate.clone())
            .union(aggregate)?
            .build()?;
        let rewritten = IcebergMetadataAggregateRewriter
            .rewrite(repeated, &state)
            .await?;
        let mut prepared_requests = vec![];
        rewritten.data.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                let source = scan
                    .source
                    .downcast_ref::<IcebergTableSource>()
                    .expect("Iceberg source");
                prepared_requests.push(
                    source
                        .prepared(&scan.filters, scan.fetch)
                        .expect("prepared request"),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(prepared_requests.len(), 2);
        assert!(Arc::ptr_eq(&prepared_requests[0], &prepared_requests[1]));
        store_context
            .prefixed
            .delete(&Path::from("manifest.avro"))
            .await?;
        store_context
            .prefixed
            .delete(&Path::from("list.avro"))
            .await?;
        assert!(read_scan.plan_files(&state, &[], None).await.is_err());
        for scan in rewritten_scans {
            let source = scan
                .source
                .downcast_ref::<IcebergTableSource>()
                .expect("Iceberg source");
            let prepared = source
                .prepared(&scan.filters, scan.fetch)
                .expect("prepared file plan");
            assert_eq!(prepared.tasks.len(), 1);
            assert!(source.prepared(&[col("id").gt(lit(2))], None).is_none());
            assert!(source.prepared(&[], Some(1)).is_none());
            for refined in [
                source.with_file_column("_file")?,
                source.with_row_index_column("_row")?,
            ] {
                let refined = refined
                    .downcast_ref::<IcebergTableSource>()
                    .expect("refined Iceberg source");
                assert!(refined.prepared(&scan.filters, scan.fetch).is_none());
            }
            source
                .scan()
                .create_physical_plan(
                    &state,
                    scan.projection.as_ref(),
                    &scan.filters,
                    scan.fetch,
                    Some(prepared),
                )
                .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn predicate_overwrite_selects_files_of_a_table_with_a_required_column() -> Result<()> {
        use datafusion::prelude::{SessionContext, col, lit};

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "n",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "k",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(2, 1000, "k", Transform::Identity)
            .build();
        let mut read_scan = IcebergScan::new_empty(
            "file:///tmp/predicate-overwrite/",
            schema,
            vec![spec.clone()],
            0,
        )?;
        let mut files = vec![];
        for key in ["a", "b"] {
            let mut file: DataFile = serde_json::from_value(serde_json::json!({
                "content": "DATA", "file_path": format!("k={key}/data.parquet"),
                "file_format": "PARQUET", "partition": [], "record_count": 1,
                "file_size_in_bytes": 100, "partition_spec_id": 0
            }))
            .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
            file.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::String(
                key.to_string(),
            )))];
            files.push(file);
        }
        let context = SessionContext::new();
        commit_data_files(&mut read_scan, &context, spec, files).await?;

        let (paths, _filter) = read_scan
            .predicate_overwrite_paths(&context.state(), &col("k").eq(lit("a")))
            .await?;
        assert_eq!(paths, vec!["k=a/data.parquet".to_string()]);
        Ok(())
    }

    #[test]
    fn identifier_fields_rely_controls_primary_key_constraints() -> Result<()> {
        use crate::spec::types::StructType;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "a",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "val",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::required(
                    3,
                    "b",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .with_identifier_field_ids([3, 1])
            .build()
            .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;

        let scan = IcebergScan::new_empty(
            "file:///tmp/rely-constraints/",
            schema,
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?;
        assert!(scan.constraints().is_none());

        let disabled = scan.clone().with_identifier_fields_rely(false);
        assert!(disabled.constraints().is_none());

        let enabled = scan.with_identifier_fields_rely(true);
        assert_eq!(
            enabled.constraints(),
            Some(&Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0, 2]
            )]))
        );
        // Row-level DML scans clear constraints.
        assert!(
            enabled
                .clone()
                .with_file_column("_file")?
                .constraints()
                .is_none()
        );
        assert!(
            enabled
                .with_row_index_column("_row")?
                .constraints()
                .is_none()
        );

        // Composite schema containing a nested identifier field must not expose partial top-level PK.
        let nested_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::required(
                    2,
                    "nested",
                    Type::Struct(StructType::new(vec![Arc::new(NestedField::required(
                        3,
                        "key",
                        Type::Primitive(PrimitiveType::Int),
                    ))])),
                )),
            ])
            .with_identifier_field_ids([1, 3])
            .build()
            .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
        let nested_scan = IcebergScan::new_empty(
            "file:///tmp/rely-nested/",
            nested_schema,
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?
        .with_identifier_fields_rely(true);
        assert!(nested_scan.constraints().is_none());

        // Deserialized schemas with unsupported identifier field types or optionality must not expose PK.
        for field_spec in [
            serde_json::json!({"id": 1, "name": "opt_id", "required": false, "type": "int"}),
            serde_json::json!({"id": 1, "name": "v_id", "required": true, "type": "variant"}),
            serde_json::json!({"id": 1, "name": "geom_id", "required": true, "type": "geometry"}),
            serde_json::json!({"id": 1, "name": "geog_id", "required": true, "type": "geography"}),
        ] {
            let invalid_schema: Schema = serde_json::from_value(serde_json::json!({
                "type": "struct",
                "schema-id": 0,
                "fields": [field_spec],
                "identifier-field-ids": [1]
            }))
            .map_err(|error| datafusion_common::plan_datafusion_err!("{error}"))?;
            let invalid_scan = IcebergScan::new_empty(
                "file:///tmp/rely-invalid/",
                invalid_schema,
                vec![PartitionSpec::unpartitioned_spec()],
                0,
            )?
            .with_identifier_fields_rely(true);
            assert!(invalid_scan.constraints().is_none());
        }
        Ok(())
    }

    #[test]
    fn set_table_metadata_skips_snapshot_history_without_statistics() -> Result<()> {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))?;
        let snap = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(1000)
            .with_manifest_list("memory:///t/metadata/snap-1.avro".to_string())
            .with_summary(crate::spec::Summary::new(crate::spec::Operation::Append))
            .with_schema_id(0)
            .build()
            .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))?;
        let mut metadata = crate::spec::TableMetadata {
            format_version: crate::spec::FormatVersion::V2,
            table_uuid: None,
            location: "memory:///t".to_string(),
            last_sequence_number: 1,
            last_updated_ms: 1000,
            last_column_id: 1,
            schemas: vec![schema.clone()],
            current_schema_id: 0,
            partition_specs: vec![PartitionSpec::unpartitioned_spec()],
            default_spec_id: 0,
            last_partition_id: 0,
            properties: HashMap::new(),
            current_snapshot_id: Some(1),
            snapshots: vec![snap.clone()],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: Some(0),
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: Some(0),
        };

        let mut scan = IcebergScan::new(
            "memory:///t/",
            schema.clone(),
            snap.clone(),
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?;
        scan.set_table_metadata(&metadata)?;
        assert!(scan.snapshots.is_empty());

        metadata.statistics.push(crate::spec::StatisticsFile {
            snapshot_id: 1,
            statistics_path: "memory:///t/metadata/s1.stats".to_string(),
            file_size_in_bytes: 100,
            file_footer_size_in_bytes: 40,
            key_metadata: None,
            blob_metadata: vec![],
        });
        scan.set_table_metadata(&metadata)?;
        assert_eq!(scan.snapshots.len(), 1);
        assert!(scan.snapshots.contains_key(&1));
        Ok(())
    }
}
