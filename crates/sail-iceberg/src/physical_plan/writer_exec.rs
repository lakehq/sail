// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::compute::{SortOptions, concat_batches};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::context::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit};
use datafusion::physical_expr::expressions::{
    CaseExpr, Column, IsNullExpr, Literal as PhysicalLiteral,
};
use datafusion::physical_expr::{
    Distribution, EquivalenceProperties, LexOrdering, OrderingRequirements, PhysicalExpr,
    PhysicalSortExpr, ScalarFunctionExpr,
};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use datafusion::prelude::SessionConfig;
use datafusion_common::{DataFusionError, Result, ScalarValue, ToDFSchema, internal_err};
use futures::StreamExt;
use futures::stream::once;
use parquet::file::properties::WriterProperties;
use sail_common_datafusion::catalog::{CatalogPartitionField, LakehouseExecutionContext};
use sail_common_datafusion::datasource::{
    MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, PhysicalSinkMode, RowLevelWriteMode,
};
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching, StructFieldMatching,
};
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::session::parquet::ParquetWriteConfig;
use sail_physical_plan::range_repartition::plan_range_exchange;
use url::Url;

use crate::datasource::type_converter::iceberg_field_to_arrow;
use crate::io::StoreContext;
use crate::operation_metrics::IcebergOperation;
use crate::operations::write::config::{DEFAULT_MAX_OPEN_WRITERS, WriterConfig};
use crate::operations::write::metrics::MetricsConfig;
use crate::operations::write::table_writer::IcebergTableWriter;
use crate::physical_plan::action_schema::{
    CommitMeta, encode_add_data_files, encode_commit_meta, encode_delete_data_files,
    encode_table_stats, iceberg_action_schema,
};
use crate::physical_plan::merge_row_projection::IcebergMergeRowProjection;
use crate::physical_plan::partition_transform_expr::IcebergPartitionTransformExpr;
use crate::physical_plan::position_delete_writer::PositionDeleteAccumulator;
use crate::physical_plan::source_partition_expr::IcebergSourcePartitionExpr;
use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::writer_options::{
    DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES, IcebergWriterExecOptions, PositionDeleteGranularity,
    WriteDistributionMode,
};
use crate::procedure::RewriteSort;
use crate::row_level_metadata::{MERGE_FILE_METADATA_COLUMN, MERGE_PARTITION_SPEC_ID_COLUMN};
use crate::spec::FormatVersion;
use crate::spec::transform::Transform;
use crate::utils::get_object_store_from_context;

#[derive(Debug)]
pub struct IcebergWriterExec {
    input: Arc<dyn ExecutionPlan>,
    table_url: Url,
    partition_columns: Vec<CatalogPartitionField>,
    sink_mode: PhysicalSinkMode,
    table_exists: bool,
    options: IcebergWriterExecOptions,
    write_context: IcebergWriteContext,
    row_level_mode: Option<RowLevelWriteMode>,
    distribution_keys: Option<Vec<Arc<dyn PhysicalExpr>>>,
    range_order: Option<LexOrdering>,
    clustered_by_partition: bool,
    pure_position_delete: bool,
    sort_order: Option<LexOrdering>,
    parquet_properties: WriterProperties,
    target_file_size_bytes: u64,
    delete_granularity: Option<PositionDeleteGranularity>,
    target_delete_file_size_bytes: u64,
    metrics: MetricsConfig,
    cache: Arc<PlanProperties>,
}

impl IcebergWriterExec {
    fn new_base(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<CatalogPartitionField>,
        sink_mode: PhysicalSinkMode,
        table_exists: bool,
        options: IcebergWriterExecOptions,
        write_context: IcebergWriteContext,
        compute_data_sort_order: bool,
    ) -> Result<Self> {
        write_context.validate_table_state(table_exists)?;
        let schema = match iceberg_action_schema() {
            Ok(s) => s,
            Err(e) => {
                log::error!("failed to initialize iceberg action schema: {e}");
                Arc::new(datafusion::arrow::datatypes::Schema::empty())
            }
        };
        let output_partitions = input.output_partitioning().partition_count().max(1);
        let cache = Self::compute_properties(schema.clone(), output_partitions);
        let properties = write_context
            .base_table
            .as_ref()
            .map(|base| base.properties.clone())
            .unwrap_or_else(|| options.table_properties.iter().cloned().collect());
        let parquet_properties = options.parquet_properties(&properties)?;
        let target_file_size_bytes = options.target_file_size(&properties)?;
        options.validate_explicit_options()?;
        let target_delete_file_size_bytes = options
            .target_delete_file_size_bytes
            .unwrap_or(DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES);
        let sort_order = if compute_data_sort_order {
            Self::data_sort_order(&input.schema(), &write_context)?
        } else {
            None
        };
        let metrics = MetricsConfig::from_properties(
            &write_context.writer_schema,
            &write_context.sort_order,
            &properties,
        )
        .map_err(DataFusionError::Plan)?;
        Ok(Self {
            input,
            table_url,
            partition_columns,
            sink_mode,
            table_exists,
            options,
            write_context,
            row_level_mode: None,
            distribution_keys: None,
            range_order: None,
            clustered_by_partition: false,
            pure_position_delete: false,
            sort_order,
            parquet_properties,
            target_file_size_bytes,
            delete_granularity: None,
            target_delete_file_size_bytes,
            metrics,
            cache,
        })
    }

    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<CatalogPartitionField>,
        sink_mode: PhysicalSinkMode,
        table_exists: bool,
        options: IcebergWriterExecOptions,
        write_context: IcebergWriteContext,
    ) -> Result<Self> {
        let mut writer = Self::new_base(
            input,
            table_url,
            partition_columns,
            sink_mode,
            table_exists,
            options,
            write_context,
            true,
        )?;
        if !writer.options.preserve_input_partitions {
            writer.configure_data_distribution()?;
        }
        Ok(writer)
    }

    fn configure_data_distribution(&mut self) -> Result<()> {
        let properties = self
            .write_context
            .base_table
            .as_ref()
            .map(|base| base.properties.clone())
            .unwrap_or_else(|| self.options.table_properties.iter().cloned().collect());
        let schema = self.input.schema();
        let keys = Self::data_partition_keys(&schema, &self.write_context)?;
        let sorted = self.sort_order.is_some();
        let fanout = self.options.fanout_enabled(&properties, sorted)?;
        let by_file = keys.is_empty()
            && self.row_level_mode == Some(RowLevelWriteMode::CopyOnWrite)
            && matches!(
                self.write_context.operation,
                Some(IcebergOperation::Delete | IcebergOperation::Update)
            );
        let mode = self.options.write_distribution_mode(
            &properties,
            !keys.is_empty() || by_file,
            sorted,
        )?;
        let ordering = Self::prepend_partition_ordering(&keys, self.sort_order.take());
        self.clustered_by_partition = !keys.is_empty() && !fanout;
        if sorted || self.clustered_by_partition {
            self.sort_order = ordering.clone();
        }
        match mode {
            WriteDistributionMode::None => {}
            WriteDistributionMode::Hash => {
                self.distribution_keys = Some(if by_file {
                    vec![Arc::new(Column::new_with_schema(
                        MERGE_FILE_COLUMN,
                        &schema,
                    )?)]
                } else {
                    keys
                });
            }
            WriteDistributionMode::Range => {
                self.range_order = if by_file && !sorted {
                    Self::prepend_partition_ordering(
                        &[
                            Arc::new(Column::new_with_schema(MERGE_FILE_COLUMN, &schema)?),
                            Arc::new(Column::new_with_schema(MERGE_ROW_INDEX_COLUMN, &schema)?),
                        ],
                        None,
                    )
                } else {
                    ordering
                };
            }
        }
        Ok(())
    }

    fn max_open_files_per_task(config: &SessionConfig) -> Option<usize> {
        config
            .get_extension::<ParquetWriteConfig>()
            .map(|config| config.max_open_files_per_task().get())
    }

    /// Insert the exchange once on the driver. Rebuilding the writer during
    /// optimization or worker decoding must retain the already planned child.
    pub(crate) fn into_plan(mut self, session: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        // Worker sessions may lack the driver's ParquetWriteConfig extension.
        self.options.max_open_files_per_task = Self::max_open_files_per_task(session.config());
        if let Some(ordering) = self.range_order.take() {
            let partitions = session.config().target_partitions();
            let sample_size = session
                .config()
                .get_extension::<SessionConfigService>()
                .map(|config| {
                    config.get_option("spark.sql.execution.rangeExchange.sampleSizePerPartition")
                })
                .transpose()?
                .flatten()
                .map(|value| {
                    value.trim().parse::<i32>().map_err(|_| {
                        datafusion_common::plan_datafusion_err!(
                            "Invalid range exchange sample size: {value}"
                        )
                    })
                })
                .transpose()?
                .unwrap_or_else(|| {
                    i32::try_from(session.config().batch_size()).unwrap_or(i32::MAX)
                });
            self.input =
                plan_range_exchange(&self.input, ordering, partitions, sample_size, session)?;
            self.cache = Self::compute_properties(
                self.schema(),
                self.input.output_partitioning().partition_count(),
            );
        }
        Ok(Arc::new(self))
    }

    pub fn new_merge(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<CatalogPartitionField>,
        sink_mode: PhysicalSinkMode,
        table_exists: bool,
        options: IcebergWriterExecOptions,
        write_context: IcebergWriteContext,
    ) -> Result<Self> {
        let is_pure_position_delete = write_context.operation == Some(IcebergOperation::Delete)
            && input.schema().index_of(MERGE_FILE_COLUMN).is_ok()
            && input.schema().index_of(MERGE_ROW_INDEX_COLUMN).is_ok();
        let properties = write_context
            .base_table
            .as_ref()
            .map(|base| base.properties.clone())
            .unwrap_or_else(|| options.table_properties.iter().cloned().collect());
        let delete_granularity = options.delete_granularity(&properties)?;
        let is_v3 = write_context
            .base_table
            .as_ref()
            .is_some_and(|base| base.format_version == FormatVersion::V3);

        let mut writer = Self::new_base(
            input,
            table_url,
            partition_columns,
            sink_mode,
            table_exists,
            options,
            write_context,
            !is_pure_position_delete,
        )?;
        writer.delete_granularity = Some(delete_granularity);
        writer.target_delete_file_size_bytes =
            writer.options.target_delete_file_size(&properties)?;
        writer.row_level_mode = Some(RowLevelWriteMode::MergeOnRead);
        writer.pure_position_delete = is_pure_position_delete;
        let mode = writer
            .options
            .distribution_mode
            .as_deref()
            .map(WriteDistributionMode::parse)
            .transpose()?
            .unwrap_or(WriteDistributionMode::Hash);
        let fanout = writer
            .options
            .fanout_enabled(&properties, writer.sort_order.is_some())?;
        let schema = writer.input.schema();
        let partitioned = writer
            .write_context
            .writer_partition_spec
            .as_ref()
            .is_some_and(|spec| !spec.is_unpartitioned());
        let file = schema
            .index_of(MERGE_FILE_COLUMN)
            .ok()
            .map(|index| Arc::new(Column::new(MERGE_FILE_COLUMN, index)) as Arc<dyn PhysicalExpr>);
        let dv_file = file.as_ref().filter(|_| is_v3);
        let typed_partition = mode == WriteDistributionMode::Range
            || (is_v3 && partitioned && mode == WriteDistributionMode::Hash);
        let mut keys =
            Self::merge_metadata_keys(&schema, typed_partition.then_some(&writer.write_context))?;
        let partition_keys = if is_pure_position_delete {
            vec![]
        } else {
            Self::data_partition_keys(&schema, &writer.write_context)?
        };
        let sorted = writer.sort_order.is_some();
        let ordering = Self::prepend_partition_ordering(&partition_keys, writer.sort_order.take());
        writer.clustered_by_partition = !partition_keys.is_empty() && !fanout;
        if writer.clustered_by_partition || sorted {
            writer.sort_order = ordering.clone();
        }
        if (!fanout || sorted) && schema.index_of(MERGE_ROW_INDEX_COLUMN).is_ok() {
            let mut columns = keys.clone();
            for name in [MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN] {
                columns.push(Arc::new(Column::new_with_schema(name, &schema)?));
            }
            writer.sort_order =
                Self::prepend_partition_ordering(&columns, writer.sort_order.take());
        }
        // Source rows have null destination values after split_position_delta.
        // An entire source partition (or file on unpartitioned tables) must
        // reach one task, even when it contains files with different DVs.
        if !partitioned {
            keys.push(
                file.clone()
                    .unwrap_or_else(|| Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(None)))),
            );
        }
        match mode {
            WriteDistributionMode::Range => {
                writer.range_order = Self::prepend_partition_ordering(&keys, ordering);
            }
            WriteDistributionMode::None if dv_file.is_none() => {}
            WriteDistributionMode::None | WriteDistributionMode::Hash => {
                if let Some(source_file) = dv_file {
                    if !typed_partition {
                        keys = vec![source_file.clone()];
                    }
                    // With unpartitioned hash distribution, all replacements
                    // share a null file key. Only "none" spreads them by value.
                    if !is_pure_position_delete
                        && (partitioned || mode == WriteDistributionMode::None)
                    {
                        writer.append_dv_data_keys(
                            &mut keys,
                            source_file.clone(),
                            partition_keys,
                        )?;
                    }
                } else if is_pure_position_delete
                    && delete_granularity == PositionDeleteGranularity::File
                {
                    keys = vec![Arc::new(Column::new_with_schema(
                        MERGE_FILE_COLUMN,
                        &schema,
                    )?)];
                } else {
                    keys.extend(partition_keys);
                }
                writer.distribution_keys = Some(keys);
            }
        }
        Ok(writer)
    }

    fn append_dv_data_keys(
        &self,
        keys: &mut Vec<Arc<dyn PhysicalExpr>>,
        source_file: Arc<dyn PhysicalExpr>,
        mut partition_keys: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<()> {
        let data_row: Arc<dyn PhysicalExpr> = Arc::new(IsNullExpr::new(source_file));
        if partition_keys.is_empty() {
            let schema = self.input.schema();
            for field in self.write_context.writer_schema.fields() {
                partition_keys.push(Arc::new(Column::new_with_schema(&field.name, &schema)?));
            }
        }
        for key in partition_keys {
            keys.push(Arc::new(CaseExpr::try_new(
                None,
                vec![(data_row.clone(), key)],
                None,
            )?));
        }
        Ok(())
    }

    pub fn new_copy_on_write(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<CatalogPartitionField>,
        options: IcebergWriterExecOptions,
        write_context: IcebergWriteContext,
    ) -> Result<Self> {
        let mut writer = Self::new_base(
            input,
            table_url,
            partition_columns,
            PhysicalSinkMode::Append,
            true,
            options,
            write_context,
            true,
        )?;
        writer.row_level_mode = Some(RowLevelWriteMode::CopyOnWrite);
        writer.configure_data_distribution()?;
        Ok(writer)
    }

    fn prepend_partition_ordering(
        partition_keys: &[Arc<dyn PhysicalExpr>],
        data_sort_order: Option<LexOrdering>,
    ) -> Option<LexOrdering> {
        // A matching sort prefix already clusters partitions. Keep its direction
        // and null placement, including finer time transforms on the same source.
        let mut prefix = partition_keys.to_vec();
        for sort in data_sort_order.iter().flatten() {
            if let Some(pos) = prefix.iter().position(|key| key.eq(&sort.expr)) {
                prefix.remove(pos);
                continue;
            }
            let (input, transform) = sort
                .expr
                .downcast_ref::<IcebergPartitionTransformExpr>()
                .map_or((&sort.expr, Transform::Identity), |expr| {
                    (expr.input(), expr.transform())
                });
            prefix.retain(|key| {
                !key.downcast_ref::<IcebergPartitionTransformExpr>()
                    .is_some_and(|expr| {
                        input.eq(expr.input()) && transform.satisfies_order_of(&expr.transform())
                    })
            });
            break;
        }
        let sort_exprs = prefix
            .iter()
            .map(|expr| PhysicalSortExpr {
                expr: Arc::clone(expr),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            })
            .chain(data_sort_order.into_iter().flatten());
        LexOrdering::new(sort_exprs)
    }

    fn data_partition_keys(
        schema: &SchemaRef,
        context: &IcebergWriteContext,
    ) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
        context
            .writer_partition_spec
            .iter()
            .flat_map(|spec| spec.fields())
            .filter(|field| field.transform != Transform::Void)
            .map(|field| {
                let source = Self::source_field_expr(schema, context, field.source_id)?;
                Self::transform_key(source, field.transform, schema)
            })
            .collect()
    }

    fn source_field_expr(
        schema: &SchemaRef,
        context: &IcebergWriteContext,
        source_id: i32,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let path = context
            .writer_schema
            .field_path_by_id(source_id)
            .ok_or_else(|| {
                datafusion_common::plan_datafusion_err!(
                    "Missing scalar Iceberg write field {source_id}"
                )
            })?;
        let Some((root, children)) = path.split_first() else {
            return internal_err!("Empty Iceberg write field path");
        };
        let mut expr =
            datafusion_expr::Expr::Column(datafusion_common::Column::from_name(&root.name));
        for field in children {
            expr = datafusion::functions::core::expr_fn::get_field(expr, field.name.as_str());
        }
        // Resolve nested access against the written type, then bind it to the input
        // with the same name matching, defaults and casts as IcebergTableWriter.
        let target = Arc::new(crate::schema_defaults::write_default_schema(
            &Schema::new(vec![iceberg_field_to_arrow(root)?]),
            &context.writer_schema,
        )?);
        let expr = datafusion::physical_expr::create_physical_expr(
            &expr,
            &Arc::clone(&target).to_dfschema()?,
            &Default::default(),
            &Default::default(),
        )?;
        SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new_relaxed_timezone(
            StructFieldMatching::Name,
        )
        .create(target, Arc::clone(schema))?
        .rewrite(expr)
    }

    fn transform_key(
        source: Arc<dyn PhysicalExpr>,
        transform: Transform,
        schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if transform == Transform::Identity {
            // Iceberg compares all NaNs equally. Normalize only the partition and
            // sort keys so Arrow keeps ties together without merging signed zeros.
            let nan = match source.data_type(schema)? {
                DataType::Float32 => ScalarValue::Float32(Some(f32::NAN)),
                DataType::Float64 => ScalarValue::Float64(Some(f64::NAN)),
                _ => return Ok(source),
            };
            return Ok(Arc::new(ScalarFunctionExpr::try_new(
                datafusion::functions::math::nanvl(),
                vec![source, Arc::new(PhysicalLiteral::new(nan))],
                schema,
                Arc::default(),
            )?));
        }
        let expr: Arc<dyn PhysicalExpr> =
            Arc::new(IcebergPartitionTransformExpr::new(source, transform));
        expr.data_type(schema)?;
        Ok(expr)
    }

    fn data_sort_order(
        schema: &SchemaRef,
        context: &IcebergWriteContext,
    ) -> Result<Option<LexOrdering>> {
        let fields = match &context.rewrite_sort {
            Some(RewriteSort::ZOrder {
                source_ids,
                var_length,
                max_output_size,
            }) => {
                let inputs = source_ids
                    .iter()
                    .map(|id| Self::source_field_expr(schema, context, *id))
                    .collect::<Result<Vec<_>>>()?;
                let expr = crate::physical_plan::IcebergZOrderExpr::try_new(
                    inputs,
                    *var_length,
                    *max_output_size,
                )?;
                expr.data_type(schema)?;
                return Ok(LexOrdering::new([PhysicalSortExpr {
                    expr: Arc::new(expr),
                    options: SortOptions {
                        descending: false,
                        nulls_first: false,
                    },
                }]));
            }
            Some(RewriteSort::Ordered { fields, .. }) => fields,
            None if context.sort_order.is_unsorted() => return Ok(None),
            None => &context.sort_order.fields,
        };
        fields
            .iter()
            .map(|field| {
                if !field.source_ids.is_empty() {
                    return datafusion_common::not_impl_err!(
                        "Iceberg multi-source sort transforms"
                    );
                }
                let source = Self::source_field_expr(schema, context, field.source_id)?;
                Ok(PhysicalSortExpr {
                    expr: Self::transform_key(source, field.transform, schema)?,
                    options: SortOptions {
                        descending: field.direction == crate::spec::SortDirection::Descending,
                        nulls_first: field.null_order == crate::spec::NullOrder::First,
                    },
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(LexOrdering::new)
    }

    fn merge_metadata_keys(
        schema: &Schema,
        partition_context: Option<&IcebergWriteContext>,
    ) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
        let spec_id = schema.index_of(MERGE_PARTITION_SPEC_ID_COLUMN).ok();
        let metadata = schema.index_of(MERGE_FILE_METADATA_COLUMN).ok();
        match (spec_id, metadata) {
            (Some(id), Some(index)) => {
                let spec_id = Arc::new(Column::new(MERGE_PARTITION_SPEC_ID_COLUMN, id));
                let metadata = Arc::new(Column::new(MERGE_FILE_METADATA_COLUMN, index));
                let partition: Arc<dyn PhysicalExpr> = if let Some(context) = partition_context {
                    Arc::new(IcebergSourcePartitionExpr::try_new(
                        spec_id.clone(),
                        metadata,
                        context,
                    )?)
                } else {
                    metadata
                };
                Ok(vec![spec_id, partition])
            }
            (None, None) => Ok(vec![
                Arc::new(PhysicalLiteral::new(ScalarValue::Int32(None))),
                Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(None))),
            ]),
            _ => Err(DataFusionError::Plan(format!(
                "Iceberg MERGE writer requires both '{MERGE_PARTITION_SPEC_ID_COLUMN}' and \
                 '{MERGE_FILE_METADATA_COLUMN}' when either delete metadata column is present"
            ))),
        }
    }

    fn compute_properties(
        schema: datafusion::arrow::datatypes::SchemaRef,
        output_partitions: usize,
    ) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(output_partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ))
    }

    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    pub fn partition_columns(&self) -> &[CatalogPartitionField] {
        &self.partition_columns
    }

    pub fn sink_mode(&self) -> &PhysicalSinkMode {
        &self.sink_mode
    }

    pub fn table_exists(&self) -> bool {
        self.table_exists
    }

    pub fn options(&self) -> &IcebergWriterExecOptions {
        &self.options
    }

    pub fn lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.options.lakehouse_table.as_ref()
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn write_context(&self) -> &IcebergWriteContext {
        &self.write_context
    }

    pub fn row_level_mode(&self) -> Option<RowLevelWriteMode> {
        self.row_level_mode
    }
}

#[async_trait]
impl ExecutionPlan for IcebergWriterExec {
    fn name(&self) -> &'static str {
        "IcebergWriterExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        match &self.distribution_keys {
            Some(expressions) => vec![Distribution::KeyPartitioned(expressions.clone())],
            None => vec![Distribution::UnspecifiedDistribution],
        }
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![self.sort_order.clone().map(OrderingRequirements::from)]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("IcebergWriterExec requires exactly one child");
        }
        let input = Arc::clone(&children[0]);
        let writer = if self.row_level_mode == Some(RowLevelWriteMode::CopyOnWrite) {
            Self::new_copy_on_write(
                input,
                self.table_url.clone(),
                self.partition_columns.clone(),
                self.options.clone(),
                self.write_context.clone(),
            )?
        } else if self.row_level_mode == Some(RowLevelWriteMode::MergeOnRead) {
            Self::new_merge(
                input,
                self.table_url.clone(),
                self.partition_columns.clone(),
                self.sink_mode.clone(),
                self.table_exists,
                self.options.clone(),
                self.write_context.clone(),
            )?
        } else {
            Self::new(
                input,
                self.table_url.clone(),
                self.partition_columns.clone(),
                self.sink_mode.clone(),
                self.table_exists,
                self.options.clone(),
                self.write_context.clone(),
            )?
        };
        Ok(Arc::new(writer))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input_partitions = self.input.output_partitioning().partition_count();
        if input_partitions == 0 {
            return internal_err!("IcebergWriterExec requires at least one input partition");
        }
        if partition >= input_partitions {
            return internal_err!(
                "IcebergWriterExec invalid partition {partition} (input partitions: {input_partitions})"
            );
        }

        let stream = self.input.execute(partition, Arc::clone(&context))?;

        let table_url = self.table_url.clone();
        let sink_mode = self.sink_mode.clone();
        let table_exists = self.table_exists;
        let row_level_mode = self.row_level_mode;
        let pure_position_delete = self.pure_position_delete;
        let clustered_by_partition = self.clustered_by_partition;
        let merge_projection = (row_level_mode.is_some() && !pure_position_delete)
            .then(|| IcebergMergeRowProjection::try_new(self.input.schema()))
            .transpose()?;
        let writes_position_deletes = row_level_mode == Some(RowLevelWriteMode::MergeOnRead)
            && self
                .input
                .schema()
                .field_with_name(MERGE_ROW_INDEX_COLUMN)
                .is_ok();
        let options = self.options.clone();
        let write_context = self.write_context.clone();
        let parquet_properties = self.parquet_properties.clone();
        let target_file_size_bytes = self.target_file_size_bytes;
        let delete_granularity = self.delete_granularity;
        let target_delete_file_size_bytes = self.target_delete_file_size_bytes;
        let metrics = self.metrics.clone();

        let schema = self.schema();
        let future = async move {
            match sink_mode {
                PhysicalSinkMode::ErrorIfExists => {
                    if table_exists {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg table already exists at path: {}",
                            table_url
                        )));
                    }
                }
                PhysicalSinkMode::IgnoreIfExists => {
                    if table_exists {
                        return Ok(RecordBatch::new_empty(schema.clone()));
                    }
                }
                PhysicalSinkMode::Append => {}
                PhysicalSinkMode::Overwrite
                | PhysicalSinkMode::OverwriteIf { .. }
                | PhysicalSinkMode::OverwritePartitions => {}
            }

            let data_location = write_context.data_location()?;
            let preserve_lineage = (row_level_mode.is_some() || write_context.rewrite_lineage)
                && !pure_position_delete
                && write_context
                    .base_table
                    .as_ref()
                    .is_some_and(|base| base.format_version == FormatVersion::V3);
            let base_table_context = write_context.base_table.as_ref();
            let data_object_store = get_object_store_from_context(&context, &data_location)?;

            let (mut writer, write_statistics_min_rows) = if pure_position_delete {
                (None, None)
            } else {
                let mut table_schema = write_context.writer_arrow_schema()?;
                if preserve_lineage {
                    table_schema =
                        Arc::new(crate::row_lineage::append_lineage_fields(&table_schema)?);
                }
                let iceberg_schema = write_context.writer_schema.clone();
                let spec_id_val = write_context.writer_partition_spec_id();
                let variant_shredding = write_context.variant_shredding.clone();
                let max_open_writers = options
                    .max_open_files_per_task
                    .or_else(|| Self::max_open_files_per_task(context.session_config()))
                    .unwrap_or(DEFAULT_MAX_OPEN_WRITERS)
                    .clamp(1, DEFAULT_MAX_OPEN_WRITERS);
                let memory_pool = context.memory_pool();
                let reservation = MemoryConsumer::new(format!("IcebergWriterExec[{partition}]"))
                    .register(memory_pool);
                let soft_memory_budget_bytes = match memory_pool.memory_limit() {
                    MemoryLimit::Finite(_) => None,
                    MemoryLimit::Infinite | MemoryLimit::Unknown => {
                        default_soft_writer_memory_budget(input_partitions)
                    }
                };
                let writer_config = WriterConfig {
                    table_schema: table_schema.clone(),
                    writer_properties: parquet_properties,
                    target_file_size_bytes,
                    sort_order_id: write_context
                        .rewrite_sort
                        .as_ref()
                        .map(RewriteSort::order_id)
                        .or_else(|| {
                            (!write_context.sort_order.is_unsorted())
                                .then_some(write_context.sort_order.order_id as i32)
                        }),
                    iceberg_schema: Arc::new(iceberg_schema),
                    partition_spec: write_context.unbound_writer_partition_spec(),
                    variant_shredding,
                    metrics,
                    max_open_writers,
                    clustered_by_partition,
                    soft_memory_budget_bytes,
                };

                let writer_root = crate::utils::url_to_object_path(&data_location)
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                let (stats_accumulator, write_statistics_min_rows) = if row_level_mode.is_none()
                    && let Some(stats_plan) = write_context.collect_on_write.as_ref()
                {
                    match crate::procedure::stats::table::WriteTableStatsAccumulator::try_new(
                        &table_schema,
                        stats_plan,
                    ) {
                        Ok(accumulator) => (Some(accumulator), Some(stats_plan.min_rows)),
                        Err(error) => {
                            log::warn!(
                                "Skipping write-time Puffin statistics collection for '{}': {error}",
                                table_url
                            );
                            (None, None)
                        }
                    }
                } else {
                    (None, None)
                };
                let writer = IcebergTableWriter::new(
                    data_object_store.clone(),
                    writer_root,
                    writer_config,
                    spec_id_val,
                    data_location.clone(),
                )
                .with_memory_reservation(reservation)
                .with_stats_accumulator(stats_accumulator);
                (Some(writer), write_statistics_min_rows)
            };

            let mut position_deletes = if writes_position_deletes {
                let base_table_context = base_table_context.ok_or_else(|| {
                    DataFusionError::Internal(
                        "Iceberg MERGE position deletes require base table state".to_string(),
                    )
                })?;
                match base_table_context.format_version {
                    FormatVersion::V1 => {
                        return Err(DataFusionError::Plan(
                            "Iceberg position delete writes require table format-version 2"
                                .to_string(),
                        ));
                    }
                    FormatVersion::V2 | FormatVersion::V3 => {}
                }
                let granularity = match delete_granularity {
                    Some(granularity) => granularity,
                    None => options.delete_granularity(&base_table_context.properties)?,
                };
                Some(PositionDeleteAccumulator::try_new(
                    base_table_context,
                    granularity,
                    target_delete_file_size_bytes,
                )?)
            } else {
                None
            };

            let mut total_rows = 0u64;
            let mut action_summary = write_context
                .operation
                .map(crate::operation_metrics::IcebergActionSummary::new);
            let mut removed_data_file_paths = BTreeSet::new();
            // Decouple upstream scan/transform from Parquet encoding and object-store uploads
            // using a small bounded channel when running inside a Tokio runtime so I/O and CPU
            // overlap without unbounded buffering.
            enum InputBatches {
                Prefetched {
                    rx: tokio::sync::mpsc::Receiver<Result<RecordBatch>>,
                    producer: Option<SpawnedTask<()>>,
                },
                Direct(SendableRecordBatchStream),
            }
            impl InputBatches {
                async fn next(&mut self) -> Option<Result<RecordBatch>> {
                    match self {
                        Self::Prefetched { rx, producer } => match rx.recv().await {
                            Some(item) => Some(item),
                            None => {
                                if let Some(handle) = producer.take()
                                    && let Err(err) = handle.join().await
                                {
                                    return Some(Err(DataFusionError::ExecutionJoin(Box::new(
                                        err,
                                    ))));
                                }
                                None
                            }
                        },
                        Self::Direct(stream) => stream.next().await,
                    }
                }
            }
            const WRITE_PREFETCH_BATCHES: usize = 1;
            let mut data = if !pure_position_delete && tokio::runtime::Handle::try_current().is_ok()
            {
                let (tx, rx) = tokio::sync::mpsc::channel(WRITE_PREFETCH_BATCHES);
                let producer = SpawnedTask::spawn(async move {
                    let mut stream = stream;
                    while let Some(batch_result) = stream.next().await {
                        let is_err = batch_result.is_err();
                        if tx.send(batch_result).await.is_err() || is_err {
                            break;
                        }
                    }
                });
                InputBatches::Prefetched {
                    rx,
                    producer: Some(producer),
                }
            } else {
                InputBatches::Direct(stream)
            };
            while let Some(batch_result) = data.next().await {
                let input_batch = batch_result?;
                if pure_position_delete {
                    if input_batch.num_rows() == 0 {
                        continue;
                    }
                    if let Some(summary) = &mut action_summary {
                        summary.add_deleted_rows(input_batch.num_rows() as u64)?;
                    }
                    if let Some(position_deletes) = &mut position_deletes {
                        let base_table_context = base_table_context.ok_or_else(|| {
                            DataFusionError::Internal(
                                "Iceberg MERGE position deletes require base table state"
                                    .to_string(),
                            )
                        })?;
                        position_deletes.add_batch(
                            base_table_context,
                            &input_batch,
                            MERGE_FILE_COLUMN,
                            MERGE_ROW_INDEX_COLUMN,
                        )?;
                    }
                    continue;
                }
                if let Some(summary) = &mut action_summary {
                    summary.add_batch(&input_batch, row_level_mode)?;
                }
                let batch = if let Some(merge_projection) = &merge_projection {
                    if let Some(position_deletes) = &mut position_deletes {
                        let base_table_context = base_table_context.ok_or_else(|| {
                            DataFusionError::Internal(
                                "Iceberg MERGE position deletes require base table state"
                                    .to_string(),
                            )
                        })?;
                        // The accumulator skips rows with null file positions.
                        position_deletes.add_batch(
                            base_table_context,
                            &input_batch,
                            MERGE_FILE_COLUMN,
                            MERGE_ROW_INDEX_COLUMN,
                        )?;
                    }
                    if row_level_mode == Some(RowLevelWriteMode::CopyOnWrite) {
                        removed_data_file_paths
                            .extend(merge_projection.removed_file_paths(&input_batch)?);
                    }
                    merge_projection.project_data_rows(
                        &input_batch,
                        row_level_mode,
                        preserve_lineage,
                    )?
                } else {
                    input_batch
                };
                let batch_row_count = batch.num_rows();
                if batch_row_count == 0 {
                    continue;
                }
                total_rows = total_rows
                    .checked_add(batch_row_count as u64)
                    .ok_or_else(|| {
                        datafusion_common::exec_datafusion_err!("Iceberg writer row count overflow")
                    })?;
                if let Some(writer) = &mut writer {
                    writer
                        .write(&batch)
                        .await
                        .map_err(DataFusionError::Execution)?;
                }
            }

            let (data_files, table_stats) = if let Some(writer) = writer {
                writer
                    .close_with_stats()
                    .await
                    .map_err(DataFusionError::Execution)?
            } else {
                (Vec::new(), Vec::new())
            };
            let referenced_data_file_paths = position_deletes
                .as_ref()
                .map(PositionDeleteAccumulator::referenced_data_file_paths)
                .unwrap_or_default();
            let delete_files = if let Some(position_deletes) = position_deletes {
                let data_store_ctx = StoreContext::new(data_object_store, &data_location)?;
                if base_table_context.is_some_and(|base| base.format_version == FormatVersion::V3) {
                    let table_store = StoreContext::new(
                        get_object_store_from_context(&context, &table_url)?,
                        &table_url,
                    )?;
                    position_deletes
                        .finish_deletion_vectors(
                            &table_store,
                            &data_store_ctx,
                            &data_location,
                            context
                                .session_config()
                                .options()
                                .execution
                                .parquet
                                .metadata_size_hint,
                        )
                        .await?
                } else {
                    position_deletes
                        .finish(&data_store_ctx, &data_location)
                        .await?
                }
            } else {
                Vec::new()
            };

            let commit_meta = CommitMeta {
                table_uri: table_url.to_string(),
                row_count: total_rows,
                removed_data_file_paths: removed_data_file_paths.into_iter().collect(),
                referenced_data_file_paths,
                skip_empty_commit: action_summary.is_none()
                    && (row_level_mode == Some(RowLevelWriteMode::CopyOnWrite)
                        || (row_level_mode == Some(RowLevelWriteMode::MergeOnRead)
                            && base_table_context
                                .is_some_and(|base| base.format_version == FormatVersion::V3))),
                action_summary,
                requirements: write_context.requirements.clone(),
                table_properties: options.table_properties,
                snapshot_properties: options.snapshot_properties,
                lakehouse_table: options.lakehouse_table,
                schema: write_context
                    .commit_writer_schema
                    .then(|| write_context.writer_schema.clone()),
                writer_schema: if write_context.commit_writer_schema {
                    write_context.legacy_base_schema.clone()
                } else {
                    Some(write_context.writer_schema.clone())
                },
                partition_spec: write_context
                    .commit_writer_partition_spec
                    .then(|| write_context.writer_partition_spec.clone())
                    .flatten(),
                write_statistics_min_rows,
            };

            let schema = iceberg_action_schema()?;
            let batches = vec![
                encode_add_data_files(data_files)?,
                encode_delete_data_files(delete_files)?,
                encode_table_stats(table_stats)?,
                encode_commit_meta(commit_meta)?,
            ];
            let batch = concat_batches(&schema, &batches)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            Ok(batch)
        };

        let stream = once(future);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

/// Estimate a soft budget per writer task when the memory pool has no known limit.
/// The per-task minimum and concurrent writes can push total usage above the
/// process budget used in this estimate.
fn default_soft_writer_memory_budget(num_partitions: usize) -> Option<usize> {
    const MIN_PER_TASK_BUDGET: usize = 16 * 1024 * 1024;
    const MAX_PER_TASK_BUDGET: usize = 64 * 1024 * 1024;
    const MAX_PROCESS_BUDGET: usize = 256 * 1024 * 1024;
    const PROCESS_BUDGET_DIVISOR: u64 = 8;

    let available = sail_common::process_memory::available_memory()?;
    let process_budget = usize::try_from(available / PROCESS_BUDGET_DIVISOR)
        .unwrap_or(MAX_PROCESS_BUDGET)
        .min(MAX_PROCESS_BUDGET);
    let per_task = process_budget / num_partitions.max(1);
    Some(per_task.clamp(MIN_PER_TASK_BUDGET, MAX_PER_TASK_BUDGET))
}

impl DisplayAs for IcebergWriterExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "IcebergWriterExec(table_path={}", self.table_url)?;
                if let Some(mode) = self.row_level_mode {
                    write!(f, ", row_level_mode={mode:?}")?;
                }
                write!(f, ")")
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: iceberg")?;
                write!(f, "table_path={}", self.table_url)?;
                if let Some(mode) = self.row_level_mode {
                    write!(f, ", row_level_mode={mode:?}")?;
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, SchemaRef, TimeUnit};
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use object_store::ObjectStore;
    use sail_common_datafusion::catalog::PartitionTransform;
    use sail_common_datafusion::datasource::{MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN};

    use super::*;
    use crate::operations::bootstrap::{NewTableMetadataStyle, bootstrap_empty_table_metadata};
    use crate::physical_plan::action_schema::decode_actions_and_meta_from_batch;
    use crate::spec::PartitionSpec;
    use crate::spec::types::{NestedField, PrimitiveType, Type};

    fn merge_input_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new(MERGE_FILE_COLUMN, DataType::Utf8, true),
            Field::new(MERGE_ROW_INDEX_COLUMN, DataType::Int64, true),
            Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, true),
            Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, true),
            Field::new(OPERATION_COLUMN, DataType::Int32, false),
            Field::new(MERGE_SOURCE_METRIC_COLUMN, DataType::Int64, true),
        ]))
    }

    fn iceberg_writer(
        merge_row_intents: bool,
        partition_columns: Vec<CatalogPartitionField>,
    ) -> IcebergWriterExec {
        iceberg_writer_for_schema(merge_row_intents, partition_columns, merge_input_schema())
    }

    fn iceberg_writer_for_schema(
        merge_row_intents: bool,
        partition_columns: Vec<CatalogPartitionField>,
        input_schema: SchemaRef,
    ) -> IcebergWriterExec {
        let writer_input_schema = if merge_row_intents {
            IcebergMergeRowProjection::try_new(Arc::clone(&input_schema))
                .expect("merge projection")
                .data_schema()
        } else {
            Arc::clone(&input_schema)
        };
        let input = Arc::new(EmptyExec::new(input_schema));
        let table_url = Url::parse("file:///tmp/table/").expect("table URL");
        let options = IcebergWriterExecOptions::default();
        let write_context = crate::physical_plan::prepare_iceberg_write_context(
            &table_url,
            None,
            &options,
            &partition_columns,
            &PhysicalSinkMode::Append,
            writer_input_schema.as_ref(),
        )
        .expect("write context");
        if merge_row_intents {
            IcebergWriterExec::new_merge(
                input,
                table_url,
                partition_columns,
                PhysicalSinkMode::Append,
                false,
                options,
                write_context,
            )
            .expect("merge writer")
        } else {
            IcebergWriterExec::new(
                input,
                table_url,
                partition_columns,
                PhysicalSinkMode::Append,
                false,
                options,
                write_context,
            )
            .expect("writer")
        }
    }

    fn assert_column(expression: &Arc<dyn PhysicalExpr>, name: &str, index: usize) {
        let column = expression
            .downcast_ref::<Column>()
            .expect("physical column");
        assert_eq!(column.name(), name);
        assert_eq!(column.index(), index);
    }

    fn assert_literal(expression: &Arc<dyn PhysicalExpr>, expected: ScalarValue) {
        let literal = expression
            .downcast_ref::<PhysicalLiteral>()
            .expect("physical literal");
        assert_eq!(literal.value(), &expected);
    }

    fn hash_expressions(distributions: &[Distribution]) -> &[Arc<dyn PhysicalExpr>] {
        assert_eq!(distributions.len(), 1);
        distributions
            .first()
            .and_then(|distribution| match distribution {
                Distribution::KeyPartitioned(expressions) => Some(expressions.as_slice()),
                _ => None,
            })
            .expect("MERGE should require hash partitioning")
    }

    fn input_distributions(plan: &dyn ExecutionPlan) -> Vec<Distribution> {
        plan.input_distribution_requirements().into_per_child()
    }

    #[test]
    fn unpartitioned_merge_hashes_file_delete_keys() {
        let writer = iceberg_writer(true, vec![]);
        let distributions = input_distributions(&writer);
        let expressions = hash_expressions(&distributions);

        assert_eq!(expressions.len(), 3);
        assert_column(&expressions[0], MERGE_PARTITION_SPEC_ID_COLUMN, 4);
        assert_column(&expressions[1], MERGE_FILE_METADATA_COLUMN, 5);
        assert_column(&expressions[2], MERGE_FILE_COLUMN, 2);
    }

    #[test]
    fn partitioned_merge_hashes_table_partition_transforms() {
        let partition_columns = vec![
            CatalogPartitionField {
                column: "id".to_string(),
                transform: None,
            },
            CatalogPartitionField {
                column: "event_time".to_string(),
                transform: Some(PartitionTransform::Day),
            },
        ];
        let writer = iceberg_writer(true, partition_columns);
        let distributions = input_distributions(&writer);
        let expressions = hash_expressions(&distributions);

        assert_eq!(expressions.len(), 4);
        assert_column(&expressions[0], MERGE_PARTITION_SPEC_ID_COLUMN, 4);
        assert_column(&expressions[1], MERGE_FILE_METADATA_COLUMN, 5);
        assert_column(&expressions[2], "id", 0);
        let transform = expressions[3]
            .downcast_ref::<IcebergPartitionTransformExpr>()
            .expect("Iceberg day transform");
        assert_eq!(transform.transform(), Transform::Day);
        assert_column(transform.input(), "event_time", 1);
    }

    #[test]
    fn unpartitioned_insert_only_merge_hashes_null_file_delete_keys() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new(OPERATION_COLUMN, DataType::Int32, false),
        ]));
        let writer = iceberg_writer_for_schema(true, vec![], schema);
        let distributions = input_distributions(&writer);
        let expressions = hash_expressions(&distributions);

        assert_eq!(expressions.len(), 3);
        assert_literal(&expressions[0], ScalarValue::Int32(None));
        assert_literal(&expressions[1], ScalarValue::Utf8(None));
        assert_literal(&expressions[2], ScalarValue::Utf8(None));
    }

    #[test]
    fn partitioned_insert_only_merge_hashes_null_metadata_and_transform() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new(OPERATION_COLUMN, DataType::Int32, false),
        ]));
        let partition_columns = vec![CatalogPartitionField {
            column: "event_time".to_string(),
            transform: Some(PartitionTransform::Day),
        }];
        let writer = iceberg_writer_for_schema(true, partition_columns, schema);
        let distributions = input_distributions(&writer);
        let expressions = hash_expressions(&distributions);

        assert_eq!(expressions.len(), 3);
        assert_literal(&expressions[0], ScalarValue::Int32(None));
        assert_literal(&expressions[1], ScalarValue::Utf8(None));
        let transform = expressions[2]
            .downcast_ref::<IcebergPartitionTransformExpr>()
            .expect("Iceberg day transform");
        assert_eq!(transform.transform(), Transform::Day);
        assert_column(transform.input(), "event_time", 1);
    }

    #[test]
    fn ordinary_writes_preserve_upstream_distribution() {
        assert!(matches!(
            input_distributions(&iceberg_writer(false, vec![])).as_slice(),
            [Distribution::UnspecifiedDistribution]
        ));
    }

    #[test]
    fn ordinary_partitioned_writes_respect_distribution_mode_and_clustered_ordering() {
        let partition_columns = vec![CatalogPartitionField {
            column: "event_time".to_string(),
            transform: Some(PartitionTransform::Day),
        }];
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
        ]));
        let table_url = Url::parse("file:///tmp/table/").expect("table URL");

        // Default partitioned write: Hash by transformed partition key with streaming fanout.
        let default_options = IcebergWriterExecOptions::default();
        let write_context = crate::physical_plan::prepare_iceberg_write_context(
            &table_url,
            None,
            &default_options,
            &partition_columns,
            &PhysicalSinkMode::Append,
            input_schema.as_ref(),
        )
        .expect("write context");
        let writer = IcebergWriterExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
            table_url.clone(),
            partition_columns.clone(),
            PhysicalSinkMode::Append,
            false,
            default_options,
            write_context.clone(),
        )
        .expect("default partitioned writer");
        let distributions = input_distributions(&writer);
        let expressions = hash_expressions(&distributions);
        assert_eq!(expressions.len(), 1);
        let transform = expressions[0]
            .downcast_ref::<IcebergPartitionTransformExpr>()
            .expect("Iceberg day transform");
        assert_eq!(transform.transform(), Transform::Day);
        assert!(!writer.clustered_by_partition);
        assert!(writer.required_input_ordering()[0].is_none());

        // Disabling fanout requires local ordering by the partition transform.
        let clustered_writer = IcebergWriterExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
            table_url.clone(),
            partition_columns.clone(),
            PhysicalSinkMode::Append,
            false,
            IcebergWriterExecOptions {
                fanout_enabled: Some(false),
                ..Default::default()
            },
            write_context.clone(),
        )
        .expect("clustered writer");
        assert_eq!(
            hash_expressions(&input_distributions(&clustered_writer)).len(),
            1
        );
        assert!(clustered_writer.clustered_by_partition);
        assert!(clustered_writer.required_input_ordering()[0].is_some());

        let range_writer = IcebergWriterExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
            table_url.clone(),
            partition_columns.clone(),
            PhysicalSinkMode::Append,
            false,
            IcebergWriterExecOptions {
                distribution_mode: Some("range".to_string()),
                ..Default::default()
            },
            write_context.clone(),
        )
        .expect("range writer");
        assert!(matches!(
            input_distributions(&range_writer).as_slice(),
            [Distribution::UnspecifiedDistribution]
        ));
        let range = range_writer.range_order.as_ref().expect("range exchange");
        assert_eq!(range.len(), 1);
        assert_eq!(
            range[0]
                .expr
                .downcast_ref::<IcebergPartitionTransformExpr>()
                .expect("day")
                .transform(),
            Transform::Day
        );
        assert!(!range_writer.clustered_by_partition);
        assert!(range_writer.required_input_ordering()[0].is_none());

        // distribution_mode = none disables hash shuffle and partition-key ordering.
        let none_writer = IcebergWriterExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
            table_url.clone(),
            partition_columns.clone(),
            PhysicalSinkMode::Append,
            false,
            IcebergWriterExecOptions {
                distribution_mode: Some("none".to_string()),
                ..Default::default()
            },
            write_context.clone(),
        )
        .expect("none distribution writer");
        assert!(matches!(
            input_distributions(&none_writer).as_slice(),
            [Distribution::UnspecifiedDistribution]
        ));
        assert!(!none_writer.clustered_by_partition);
        assert!(none_writer.required_input_ordering()[0].is_none());

        // preserve_input_partitions bypasses distribution and partition-key ordering.
        let preserved = IcebergWriterExec::new(
            Arc::new(EmptyExec::new(input_schema)),
            table_url,
            partition_columns,
            PhysicalSinkMode::Append,
            false,
            IcebergWriterExecOptions {
                preserve_input_partitions: true,
                ..Default::default()
            },
            write_context,
        )
        .expect("preserved partitions writer");
        assert!(matches!(
            input_distributions(&preserved).as_slice(),
            [Distribution::UnspecifiedDistribution]
        ));
        assert!(!preserved.clustered_by_partition);
    }

    #[test]
    fn pure_mor_delete_uses_pruned_metadata_distribution_and_skips_data_sort() {
        use crate::physical_plan::write_context::IcebergBaseWriteContext;
        use crate::spec::{NullOrder, SortDirection, SortField, SortOrder};

        let pruned_delete_schema = Arc::new(Schema::new(vec![
            Field::new(MERGE_FILE_COLUMN, DataType::Utf8, false),
            Field::new(MERGE_ROW_INDEX_COLUMN, DataType::Int64, false),
            Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, false),
            Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, false),
            Field::new(OPERATION_COLUMN, DataType::Int32, false),
        ]));
        let table_url = Url::parse("file:///tmp/mor_delete/").expect("table URL");
        let full_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let partition_columns = vec![CatalogPartitionField {
            column: "id".to_string(),
            transform: None,
        }];
        let options = IcebergWriterExecOptions::default();
        let mut base_context = crate::physical_plan::prepare_iceberg_write_context(
            &table_url,
            None,
            &options,
            &partition_columns,
            &PhysicalSinkMode::Append,
            full_schema.as_ref(),
        )
        .expect("write context");
        base_context.operation = Some(IcebergOperation::Delete);
        base_context.sort_order = SortOrder {
            order_id: 1,
            fields: vec![SortField {
                source_id: 2,
                source_ids: vec![],
                transform: Transform::Identity,
                direction: SortDirection::Descending,
                null_order: NullOrder::First,
            }],
        };

        // A partitioned V3 DELETE hashes by source spec and partition and skips table data sort.
        let mut v3_context = base_context.clone();
        v3_context.base_table = Some(IcebergBaseWriteContext {
            format_version: FormatVersion::V3,
            partition_specs: vec![],
            default_spec_id: 0,
            properties: Default::default(),
            last_column_id: 2,
            current_schema_id: 0,
            last_partition_id: 1000,
            current_snapshot_id: Some(1),
        });
        let v3_writer = IcebergWriterExec::new_merge(
            Arc::new(EmptyExec::new(Arc::clone(&pruned_delete_schema))),
            table_url.clone(),
            partition_columns.clone(),
            PhysicalSinkMode::Append,
            true,
            options.clone(),
            v3_context,
        )
        .expect("v3 pure delete writer");
        assert!(v3_writer.pure_position_delete);
        assert!(v3_writer.required_input_ordering()[0].is_none());
        let v3_dists = input_distributions(&v3_writer);
        let v3_exprs = hash_expressions(&v3_dists);
        assert_eq!(v3_exprs.len(), 2);
        assert_column(&v3_exprs[0], MERGE_PARTITION_SPEC_ID_COLUMN, 2);
        assert!(
            v3_exprs[1]
                .downcast_ref::<IcebergSourcePartitionExpr>()
                .is_some()
        );

        // V2 partitioned pure MoR DELETE (partition granularity) hashes by (spec_id, file_metadata).
        let mut v2_context = base_context;
        v2_context.base_table = Some(IcebergBaseWriteContext {
            format_version: FormatVersion::V2,
            partition_specs: vec![],
            default_spec_id: 0,
            properties: Default::default(),
            last_column_id: 2,
            current_schema_id: 0,
            last_partition_id: 1000,
            current_snapshot_id: Some(1),
        });
        let v2_writer = IcebergWriterExec::new_merge(
            Arc::new(EmptyExec::new(pruned_delete_schema)),
            table_url,
            partition_columns,
            PhysicalSinkMode::Append,
            true,
            options,
            v2_context,
        )
        .expect("v2 pure delete writer");
        assert!(v2_writer.pure_position_delete);
        assert!(v2_writer.required_input_ordering()[0].is_none());
        let v2_dists = input_distributions(&v2_writer);
        let v2_exprs = hash_expressions(&v2_dists);
        assert_eq!(v2_exprs.len(), 2);
        assert_column(&v2_exprs[0], MERGE_PARTITION_SPEC_ID_COLUMN, 2);
        assert_column(&v2_exprs[1], MERGE_FILE_METADATA_COLUMN, 3);
    }

    #[test]
    fn v3_merge_colocates_source_files_and_distributes_inserts_by_mode() {
        use datafusion::arrow::array::{
            ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray, new_null_array,
        };

        use crate::physical_plan::write_context::IcebergBaseWriteContext;

        for (partitioned, mode) in [
            (false, "hash"),
            (false, "none"),
            (true, "hash"),
            (true, "none"),
        ] {
            let partition_columns = if partitioned {
                vec![CatalogPartitionField {
                    column: "id".to_string(),
                    transform: None,
                }]
            } else {
                vec![]
            };
            let mut original = iceberg_writer(true, partition_columns);
            original.options.distribution_mode = Some(mode.to_string());
            let mut context = original.write_context.clone();
            context.base_table = Some(IcebergBaseWriteContext {
                format_version: FormatVersion::V3,
                partition_specs: vec![],
                default_spec_id: 0,
                properties: Default::default(),
                last_column_id: 2,
                current_schema_id: 0,
                last_partition_id: 1000,
                current_snapshot_id: Some(1),
            });
            let writer = IcebergWriterExec::new_merge(
                original.input,
                original.table_url,
                original.partition_columns,
                original.sink_mode,
                true,
                original.options,
                context,
            )
            .expect("V3 merge writer");
            let schema = merge_input_schema();
            let mut columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(TimestampMicrosecondArray::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![
                    Some("same.parquet"),
                    Some("same.parquet"),
                    None,
                    None,
                ])),
            ];
            columns.extend(schema.fields().iter().skip(3).map(|field| {
                if field.name() == OPERATION_COLUMN {
                    Arc::new(datafusion::arrow::array::Int32Array::from(vec![0; 4])) as ArrayRef
                } else {
                    new_null_array(field.data_type(), 4)
                }
            }));
            let batch = RecordBatch::try_new(schema, columns).expect("input");
            let distributions = input_distributions(&writer);
            let values = hash_expressions(&distributions)
                .iter()
                .map(|expr| {
                    expr.evaluate(&batch)
                        .expect("distribution key")
                        .into_array(4)
                        .expect("array")
                })
                .collect::<Vec<_>>();
            let keys = (0..4)
                .map(|row| {
                    values
                        .iter()
                        .map(|array| ScalarValue::try_from_array(array, row).expect("scalar"))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            assert_eq!(keys[0], keys[1]);
            if !partitioned && mode == "hash" {
                assert_eq!(keys[2], keys[3]);
            } else {
                assert_ne!(keys[2], keys[3]);
            }
        }
    }

    #[test]
    fn writers_use_pinned_metadata_without_worker_metadata_reads() {
        futures::executor::block_on(async {
            let table_url =
                Url::parse("file:///tmp/iceberg-pinned-writer-context/").expect("table URL");
            let planning_store: Arc<dyn ObjectStore> =
                Arc::new(object_store::memory::InMemory::new());
            let planning_store_context =
                StoreContext::new(planning_store, &table_url).expect("planning store context");
            let iceberg_schema = crate::spec::Schema::builder()
                .with_schema_id(1)
                .with_fields([Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .expect("Iceberg schema");
            let table_properties = vec![("format-version".to_string(), "2".to_string())];
            let bootstrap = bootstrap_empty_table_metadata(
                &table_url,
                &planning_store_context,
                iceberg_schema.clone(),
                PartitionSpec::unpartitioned_spec(),
                &table_properties,
                NewTableMetadataStyle::Hadoop,
            )
            .await
            .expect("base metadata");
            let input_schema = Arc::new(
                crate::datasource::type_converter::iceberg_schema_to_arrow(&iceberg_schema)
                    .expect("Arrow schema"),
            );
            let options = IcebergWriterExecOptions::default();
            let write_context = crate::physical_plan::prepare_iceberg_write_context(
                &table_url,
                Some(&bootstrap.table_metadata),
                &options,
                &[],
                &PhysicalSinkMode::Append,
                input_schema.as_ref(),
            )
            .expect("write context");
            let expected_requirements = write_context.requirements.clone();
            let equality_write_context = write_context.clone();
            let writer = IcebergWriterExec::new(
                Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
                table_url.clone(),
                vec![],
                PhysicalSinkMode::Append,
                true,
                options,
                write_context,
            )
            .expect("writer");

            let worker_store: Arc<dyn ObjectStore> =
                Arc::new(object_store::memory::InMemory::new());
            let session = SessionContext::new();
            session.runtime_env().register_object_store(
                &Url::parse("file:///").expect("object store URL"),
                worker_store,
            );

            let mut output = writer
                .execute(0, session.task_ctx())
                .expect("writer output stream");
            let batch = output
                .next()
                .await
                .expect("writer output")
                .expect("writer batch");
            let (_, _, commit_meta) =
                decode_actions_and_meta_from_batch(&batch).expect("commit metadata");
            assert_eq!(
                commit_meta
                    .first()
                    .expect("commit metadata action")
                    .requirements,
                expected_requirements
            );

            let equality_writer = crate::physical_plan::IcebergEqualityDeleteWriterExec::new(
                Arc::new(EmptyExec::new(input_schema)),
                table_url,
                table_properties,
                None,
                None,
                equality_write_context,
                None,
            )
            .expect("equality delete writer");
            let mut equality_output = equality_writer
                .execute(0, session.task_ctx())
                .expect("equality writer output stream");
            equality_output
                .next()
                .await
                .expect("equality writer output")
                .expect("equality writer batch");
        });
    }
}
