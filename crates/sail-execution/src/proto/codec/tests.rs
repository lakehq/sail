// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::common::config::CsvOptions;
use datafusion::common::parsers::CompressionTypeVariant;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, plan_datafusion_err, plan_err};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::TaskContext;
use datafusion::functions::core::input_file_name::InputFileNameFunc;
use datafusion::functions::core::with_metadata::WithMetadataFunc;
use datafusion::functions::datetime::date_part::DatePartFunc;
use datafusion::functions::datetime::date_trunc::DateTruncFunc;
use datafusion::functions_window::cume_dist::cume_dist_udwf;
use datafusion::functions_window::lead_lag::{lag_udwf, lead_udwf};
use datafusion::functions_window::nth_value::{first_value_udwf, last_value_udwf, nth_value_udwf};
use datafusion::functions_window::rank::{dense_rank_udwf, percent_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{AggregateUDF, ScalarUDF, ScalarUDFImpl, WindowUDF};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::{
    HigherOrderFunctionExpr, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_expr_common::physical_expr::proto_decode::{
    PhysicalExprDecode, PhysicalExprDecodeCtx,
};
use datafusion::physical_expr_common::physical_expr::proto_encode::{
    PhysicalExprEncode, PhysicalExprEncodeCtx,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::sorts::partitioned_topk::{PartitionedTopKExec, WindowFnKind};
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalPlanDecodeContext};
use datafusion_proto::protobuf::PhysicalExprNode;
use prost::Message;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_common_datafusion::input_file::{
    InputFileBlockLengthFunc, InputFileBlockStartFunc, InputFileMetadataSource,
};
use sail_common_datafusion::min_max::min_max_agg::{Max, Min};
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionCastMode, SchemaEvolutionDefaultExpr,
    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching, StructFieldMatching,
};
use sail_common_datafusion::uuid::UuidCast;
use sail_data_source::formats::arrow::ArrowSource;
use sail_data_source::formats::avro::AvroSource;
use sail_data_source::formats::csv::CsvSource;
use sail_delta_lake::physical_plan::{
    DeletionVectorRowOperationMode, DeletionVectorRowsWriterConfig, DeletionVectorRowsWriterExec,
    DeltaCommitContext, DeltaCommitExec, DeltaDiscoveryExec, DeltaPathKey, DeltaScanByAddsExec,
};
use sail_function::aggregate::approx_percentile::ApproxPercentileCont;
use sail_function::aggregate::array_agg::ArrayAgg;
use sail_function::aggregate::first_last::{FirstValue, LastValue};
use sail_function::aggregate::vector_avg::VectorAvg;
use sail_function::aggregate::vector_sum::VectorSum;
use sail_function::scalar::array::sequence::Sequence;
use sail_function::scalar::collection::element::CollectionElement;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::{ToUtf8, ToUtf8View};
use sail_function::scalar::correlation_cast::CorrelationCast;
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzMode};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_format::DateFormat;
use sail_function::scalar::datetime::date_part::{DatePart, IntegerDatePart};
use sail_function::scalar::datetime::date_trunc::DateTrunc;
use sail_function::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, DayTimeIntervalToCalendarInterval, YearMonthInterval,
};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;
use sail_function::scalar::explode::MapExplodeEntry;
use sail_function::scalar::json::ToJson;
use sail_function::scalar::math::sqrt::Sqrt;
use sail_function::scalar::mixed_numeric::MixedNumeric;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_function::scalar::spark_order_key::SparkOrderKey;
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_function::scalar::string::lower::LowerFunc;
use sail_function::scalar::string::ltrim::LtrimFunc;
use sail_function::scalar::string::replace::ReplaceFunc;
use sail_function::scalar::string::rtrim::RtrimFunc;
use sail_function::scalar::string::upper::UpperFunc;
use sail_function::scalar::variant::variant_explode::VariantExplodeUdf;
use sail_function::scalar::variant::variant_to_json::VariantToJsonUdf;
use sail_function::scalar::vector::cosine_similarity::VectorCosineSimilarity;
use sail_function::scalar::vector::inner_product::VectorInnerProduct;
use sail_function::scalar::vector::l2_distance::VectorL2Distance;
use sail_function::scalar::vector::norm::VectorNorm;
use sail_function::scalar::vector::normalize::VectorNormalize;
use sail_function::window::{FirstLastValue, FirstLastValueKind, Ntile};
use sail_iceberg::physical_plan::{
    IcebergCommitExec, IcebergDeleteApplyExec, IcebergEqualityDeleteWriterExec,
    IcebergFileTasksExec, IcebergMergeMetadataExec, IcebergMetadataRelationExec,
    IcebergPartitionTransformExpr, IcebergRewriteExec, IcebergScanByDataFilesExec,
    IcebergWriterExec,
};
use sail_iceberg::spec::Transform as IcebergTransform;
use sail_iceberg::{IcebergWriterExecOptions, SnapshotUpdateKind};
use sail_physical_plan::data_source::RemoteDataSourceExec;
use sail_physical_plan::lake_procedure::LakeProcedureExec;
use sail_physical_plan::range_split::{
    RangeChannelExec, RangeResampleDecisionExec, RangeResampleExec, RangeSampleOptions,
    RangeSplitPointsExec,
};
use sail_physical_plan::remote_checkpoint::{
    CheckpointDataSource, RemoteCheckpointCommitExec, RemoteCheckpointWriteExec,
};
use sail_python_udf::config::PySparkUdfConfig;
use sail_python_udf::udf::pyspark_udf::{PySparkUDF, PySparkUdfKind};
use url::Url;

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::plan::r#gen::extended_physical_expr_node::ExprKind;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::plan::r#gen::{
    ExtendedPhysicalExprNode, ExtendedPhysicalPlanNode, IcebergPartitionTransformExprNode,
};
use crate::proto::decode::{
    try_decode_message, try_decode_physical_expr, try_decode_physical_plan,
};
use crate::proto::encode::{try_encode_physical_expr, try_encode_physical_plan};

struct UnusedPhysicalExprCodecContext;

impl PhysicalExprDecode for UnusedPhysicalExprCodecContext {
    fn decode(&self, _node: &PhysicalExprNode, _schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
        plan_err!("nested expression decoding is not used by this test")
    }
}

impl PhysicalExprEncode for UnusedPhysicalExprCodecContext {
    fn encode(&self, _expr: &Arc<dyn PhysicalExpr>) -> Result<PhysicalExprNode> {
        plan_err!("nested expression encoding is not used by this test")
    }
}

fn round_trip_udf(udf: ScalarUDF) -> Result<Arc<ScalarUDF>> {
    let codec = RemoteExecutionCodec;
    let name = udf.name().to_string();
    let mut buf = vec![];
    codec.try_encode_udf(&udf, &mut buf)?;
    codec.try_decode_udf(&name, &buf)
}

fn round_trip_udaf(udaf: AggregateUDF) -> Result<Arc<AggregateUDF>> {
    let codec = RemoteExecutionCodec;
    let name = udaf.name().to_string();
    let mut buf = vec![];
    codec.try_encode_udaf(&udaf, &mut buf)?;
    codec.try_decode_udaf(&name, &buf)
}

#[test]
fn test_identity_generator_round_trip_and_invalid_codec() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use sail_physical_plan::identity_generate::{IdentityGenerateColumn, IdentityGenerateExec};
    let schema = Arc::new(Schema::new(vec![Field::new(
        "mask",
        DataType::Boolean,
        true,
    )]));
    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
    let codec = RemoteExecutionCodec;
    let context = registered_task_context()?;
    let columns = vec![
        IdentityGenerateColumn {
            output: "positive".into(),
            column_name: "IncreasingId".into(),
            mask: Some(0),
            start: 7,
            step: 3,
            high_water_mark: Some(100),
        },
        IdentityGenerateColumn {
            output: "negative".into(),
            column_name: "DecreasingId".into(),
            mask: None,
            start: -7,
            step: -3,
            high_water_mark: None,
        },
    ];
    for partitions in [1, 3, 19] {
        let plan = Arc::new(IdentityGenerateExec::try_new(
            input.clone(),
            columns.clone(),
            Some(partitions),
        )?);
        let expected_schema = plan.schema();
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&context, &codec, &bytes)?;
        #[expect(deprecated)]
        let decoded = decoded.with_new_children(vec![input.clone()])?;
        let generator = decoded
            .downcast_ref::<IdentityGenerateExec>()
            .ok_or_else(|| plan_datafusion_err!("expected generator"))?;
        assert_eq!(generator.columns(), columns);
        assert_eq!(generator.allocation_partitions(), partitions);
        assert_eq!(generator.schema(), expected_schema);
    }
    let input = try_encode_physical_plan(&codec, input)?;
    let converter = crate::proto::converter::RemotePhysicalProtoConverter::default();
    let valid = r#gen::IdentityGenerateColumn {
        output: "id".into(),
        column_name: "CustomerId".into(),
        mask_index: Some(0),
        start: 7,
        step: 3,
        high_water_mark: None,
    };
    for (columns, allocation_partitions) in [
        (vec![valid.clone()], 0),
        (vec![], 1),
        (vec![valid.clone(), valid.clone()], 1),
        (
            vec![r#gen::IdentityGenerateColumn {
                mask_index: Some(u64::MAX),
                ..valid.clone()
            }],
            1,
        ),
        (
            vec![r#gen::IdentityGenerateColumn {
                step: 0,
                ..valid.clone()
            }],
            1,
        ),
        (
            vec![r#gen::IdentityGenerateColumn {
                output: "mask".into(),
                ..valid
            }],
            1,
        ),
    ] {
        let node = ExtendedPhysicalPlanNode {
            node_kind: Some(NodeKind::IdentityGenerate(
                r#gen::IdentityGenerateExecNode {
                    input: input.clone(),
                    columns,
                    allocation_partitions,
                },
            )),
        };
        assert!(
            codec
                .try_decode(&node.encode_to_vec(), &[], &context, &converter)
                .is_err()
        );
    }
    let commit = DeltaCommitContext {
        identity_columns_to_track: vec!["positive".into()],
        identity_writer_partitions: Some(19),
        ..Default::default()
    };
    let decoded = super::delta::try_decode_delta_commit_context(
        &super::delta::try_encode_delta_commit_context(&commit)?,
    )?;
    assert_eq!(
        decoded.identity_columns_to_track,
        commit.identity_columns_to_track
    );
    assert_eq!(decoded.identity_writer_partitions, Some(19));
    Ok(())
}

#[test]
fn uuid_codec_preserves_nested_metadata_and_error_mode() -> Result<()> {
    let uuid = Field::new("u", DataType::FixedSizeBinary(16), true).with_metadata([
        (
            sail_common_datafusion::uuid::UUID_METADATA_KEY.to_string(),
            sail_common_datafusion::uuid::UUID_EXTENSION_NAME.to_string(),
        ),
        ("PARQUET:field_id".to_string(), "17".to_string()),
    ]);
    let target = Arc::new(Field::new(
        "s",
        DataType::Struct(vec![Arc::new(uuid)].into()),
        true,
    ));
    for safe in [false, true] {
        let decoded = round_trip_udf(ScalarUDF::from(UuidCast::new(target.clone(), safe)))?;
        let decoded = decoded
            .inner()
            .downcast_ref::<UuidCast>()
            .ok_or_else(|| plan_datafusion_err!("expected UuidCast"))?;
        assert_eq!(decoded.target(), &target);
        assert_eq!(decoded.safe(), safe);
    }
    Ok(())
}

#[test]
fn test_round_trip_approx_percentile_udaf() -> Result<()> {
    let decoded = round_trip_udaf(AggregateUDF::from(ApproxPercentileCont::new()))?;
    assert!(decoded.inner().is::<ApproxPercentileCont>());
    assert_eq!(decoded.name(), "percentile_approx");
    Ok(())
}

#[test]
fn test_round_trip_ported_datafusion_udafs() -> Result<()> {
    let decoded = round_trip_udaf(AggregateUDF::from(Max::new()))?;
    assert!(decoded.inner().is::<Max>());
    assert_eq!(decoded.name(), "max");
    let decoded = round_trip_udaf(AggregateUDF::from(Min::new()))?;
    assert!(decoded.inner().is::<Min>());
    assert_eq!(decoded.name(), "min");
    for is_input_pre_ordered in [false, true] {
        let decoded = round_trip_udaf(AggregateUDF::from(ArrayAgg::new(is_input_pre_ordered)))?;
        let array_agg = decoded
            .inner()
            .downcast_ref::<ArrayAgg>()
            .ok_or_else(|| plan_datafusion_err!("decoded UDAF is not ArrayAgg"))?;
        assert_eq!(array_agg.is_input_pre_ordered(), is_input_pre_ordered);
        assert_eq!(decoded.name(), "array_agg");
        let decoded = round_trip_udaf(AggregateUDF::from(FirstValue::with_input_pre_ordered(
            is_input_pre_ordered,
        )))?;
        let first_value = decoded
            .inner()
            .downcast_ref::<FirstValue>()
            .ok_or_else(|| plan_datafusion_err!("decoded UDAF is not FirstValue"))?;
        assert_eq!(first_value.is_input_pre_ordered(), is_input_pre_ordered);
        assert_eq!(decoded.name(), "first_value");
        let decoded = round_trip_udaf(AggregateUDF::from(LastValue::with_input_pre_ordered(
            is_input_pre_ordered,
        )))?;
        let last_value = decoded
            .inner()
            .downcast_ref::<LastValue>()
            .ok_or_else(|| plan_datafusion_err!("decoded UDAF is not LastValue"))?;
        assert_eq!(last_value.is_input_pre_ordered(), is_input_pre_ordered);
        assert_eq!(decoded.name(), "last_value");
    }
    Ok(())
}

#[test]
fn test_round_trip_ported_datafusion_udfs() -> Result<()> {
    // `CoalesceFunc` is covered by `test_round_trip_input_file_name_expression_udfs`.
    let decoded = round_trip_udf(ScalarUDF::from(UpperFunc::new()))?;
    downcast_udf::<UpperFunc>(&decoded, "UpperFunc")?;
    let decoded = round_trip_udf(ScalarUDF::from(LowerFunc::new()))?;
    downcast_udf::<LowerFunc>(&decoded, "LowerFunc")?;
    let decoded = round_trip_udf(ScalarUDF::from(BTrimFunc::new()))?;
    downcast_udf::<BTrimFunc>(&decoded, "BTrimFunc")?;
    let decoded = round_trip_udf(ScalarUDF::from(LtrimFunc::new()))?;
    downcast_udf::<LtrimFunc>(&decoded, "LtrimFunc")?;
    let decoded = round_trip_udf(ScalarUDF::from(RtrimFunc::new()))?;
    downcast_udf::<RtrimFunc>(&decoded, "RtrimFunc")?;
    let decoded = round_trip_udf(ScalarUDF::from(ReplaceFunc::new()))?;
    downcast_udf::<ReplaceFunc>(&decoded, "ReplaceFunc")?;
    Ok(())
}

#[test]
fn test_round_trip_vector_avg_udaf() -> Result<()> {
    let decoded = round_trip_udaf(AggregateUDF::from(VectorAvg::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorAvg>().is_some());
    assert_eq!(decoded.name(), "vector_avg");

    Ok(())
}

#[test]
fn test_round_trip_vector_sum_udaf() -> Result<()> {
    let decoded = round_trip_udaf(AggregateUDF::from(VectorSum::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorSum>().is_some());
    assert_eq!(decoded.name(), "vector_sum");

    Ok(())
}

#[test]
fn test_jev_udf_codec_preserves_async_wrapper() -> Result<()> {
    for kind in sail_function::scalar::jev::JevKind::ALL {
        let decoded = round_trip_udf(kind.udf())?;
        assert_eq!(decoded.name(), kind.name());
        assert!(decoded.as_async().is_some());
        assert_eq!(decoded.signature(), kind.udf().signature());
    }
    Ok(())
}

#[test]
fn test_python_udf_named_jev_preserves_python_codec() -> Result<()> {
    for kind in sail_function::scalar::jev::JevKind::ALL {
        let udf = PySparkUDF::new(
            PySparkUdfKind::Batch,
            kind.name().to_owned(),
            vec![1, 2, 3],
            true,
            vec![DataType::Utf8],
            DataType::Utf8,
            Arc::new(PySparkUdfConfig::default()),
        );
        let decoded = round_trip_udf(ScalarUDF::from(udf))?;
        assert_eq!(decoded.name(), kind.name());
        assert!(decoded.as_async().is_none());
        let decoded = downcast_udf::<PySparkUDF>(&decoded, kind.name())?;
        assert_eq!(decoded.payload(), &[1, 2, 3]);
    }
    Ok(())
}

fn downcast_udf<'a, T: ScalarUDFImpl>(udf: &'a ScalarUDF, name: &str) -> Result<&'a T> {
    udf.inner()
        .downcast_ref::<T>()
        .ok_or_else(|| plan_datafusion_err!("decoded UDF should be {name}"))
}

fn round_trip_udwf(udwf: WindowUDF) -> Result<Arc<WindowUDF>> {
    round_trip_udwf_arc(Arc::new(udwf))
}

fn round_trip_udwf_arc(udwf: Arc<WindowUDF>) -> Result<Arc<WindowUDF>> {
    let codec = RemoteExecutionCodec;
    let name = udwf.name().to_string();
    let mut buf = vec![];
    codec.try_encode_udwf(udwf.as_ref(), &mut buf)?;
    codec.try_decode_udwf(&name, &buf)
}

#[test]
fn round_trip_iceberg_delete_descriptors_preserves_keys_and_puffin_ranges() -> Result<()> {
    use sail_iceberg::spec::delete_index::{EqualityDeleteFile, PositionDeleteFile};
    use sail_iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Type};

    let iceberg_schema = sail_iceberg::spec::Schema::builder()
        .with_fields([Arc::new(NestedField::optional(
            2,
            "key",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
    let mut positional = vec![
        PositionDeleteFile::DeletionVector {
            path: "data/shared.puffin".into(),
            range: 4..36,
            cardinality: 1,
        },
        PositionDeleteFile::DeletionVector {
            path: "data/shared.puffin".into(),
            range: 36..100,
            cardinality: 3,
        },
    ];
    let formats = [
        DataFileFormat::Parquet,
        DataFileFormat::Avro,
        DataFileFormat::Orc,
    ];
    positional.extend(formats.map(|file_format| PositionDeleteFile::File {
        path: format!("data/positions.{file_format:?}"),
        size: 123,
        file_format,
    }));
    let equality = formats
        .map(|file_format| EqualityDeleteFile {
            path: format!("data/equality.{file_format:?}"),
            size: 456,
            file_format,
            equality_ids: vec![2],
        })
        .to_vec();
    let input = MemorySourceConfig::try_new_exec(&[vec![]], schema.clone(), None)?;
    let plan = IcebergDeleteApplyExec::new(
        input,
        "data/input.parquet".into(),
        positional.clone(),
        equality.clone(),
        "s3://bucket/table".into(),
        iceberg_schema.clone(),
    );
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(plan))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<IcebergDeleteApplyExec>()
        .ok_or_else(|| plan_datafusion_err!("expected delete apply"))?;
    assert_eq!(decoded.positional_deletes(), positional);
    assert_eq!(decoded.equality_deletes(), equality);
    assert_eq!(decoded.iceberg_schema(), &iceberg_schema);
    assert_eq!(decoded.schema(), schema);
    assert_eq!(decoded.data_file_path(), "data/input.parquet");
    assert_eq!(decoded.table_url(), "s3://bucket/table");
    Ok(())
}

#[test]
fn round_trip_iceberg_metadata_and_file_tasks_preserves_work_assignment() -> Result<()> {
    use sail_iceberg::physical_plan::file_tasks_exec::{
        IcebergFileTask, IdentityPartitionDefaults,
    };

    let schema = Arc::new(Schema::new(vec![Field::new(
        "file_path",
        DataType::Utf8,
        false,
    )]));
    let scan = serde_json::json!({
        "table_url": "s3://bucket/table",
        "metadata_location": "s3://bucket/table/metadata/v7.metadata.json",
        "relation": "Files", "source": {"ManifestEntries": {
            "groups": [[], []],
            "selection": {"statuses": ["ADDED", "EXISTING"], "content": null}
        }},
        "projection": [0], "limit": 12
    });
    let metadata = IcebergMetadataRelationExec::try_from_serialized(schema, &scan.to_string())?;
    let expected_scan = metadata.serialized_scan()?;
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(metadata))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<IcebergMetadataRelationExec>()
        .ok_or_else(|| plan_datafusion_err!("expected metadata relation scan"))?;
    assert_eq!(decoded.serialized_scan()?, expected_scan);
    assert_eq!(
        decoded.properties().output_partitioning().partition_count(),
        2
    );

    let default = sail_common_datafusion::schema_evolution::encode_field_default(
        &ScalarValue::Utf8(Some("x".into())),
    )?;
    let partition_defaults: IdentityPartitionDefaults =
        serde_json::from_value(serde_json::json!({"2": default}))
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))?;
    let tasks = IcebergFileTasksExec::try_new(
        (0..6)
            .map(|group| {
                vec![IcebergFileTask {
                    path: format!("s3://bucket/table/data/{group}.parquet"),
                    size: 1_000,
                    records: 10,
                    spec_id: group,
                    identity_partition_defaults: partition_defaults.clone(),
                    rewrite_scan_context: None,
                }]
            })
            .collect(),
    )?;
    let expected_groups = tasks.serialized_groups()?;
    let scan = IcebergScanByDataFilesExec::new(
        Arc::new(tasks),
        "s3://bucket/table".to_string(),
        Arc::new(Schema::empty()),
        None,
        None,
        None,
    )?
    .preserve_file_groups();
    let assignments = vec![vec![0, 3, 5], vec![1, 2, 4]];
    let runner = IcebergRewriteExec::try_new(Arc::new(scan), assignments.clone())?;
    let bytes = try_encode_physical_plan(&codec, Arc::new(runner))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let runner = decoded
        .downcast_ref::<IcebergRewriteExec>()
        .ok_or_else(|| plan_datafusion_err!("expected rewrite runner"))?;
    assert_eq!(runner.assignments(), assignments);
    assert_eq!(
        runner.properties().output_partitioning().partition_count(),
        2
    );
    let decoded = runner.input();
    let decoded = decoded
        .downcast_ref::<IcebergScanByDataFilesExec>()
        .ok_or_else(|| plan_datafusion_err!("expected grouped data file scan"))?;
    assert!(decoded.preserves_file_groups());
    assert_eq!(decoded.benefits_from_input_partitioning(), vec![false]);
    let decoded = decoded.input();
    let decoded = decoded
        .downcast_ref::<IcebergFileTasksExec>()
        .ok_or_else(|| plan_datafusion_err!("expected file tasks"))?;
    assert_eq!(decoded.serialized_groups()?, expected_groups);
    assert_eq!(
        decoded.properties().output_partitioning().partition_count(),
        6
    );
    Ok(())
}

#[test]
fn test_round_trip_tail() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use sail_physical_plan::tail::TailExec;

    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let plan: Arc<dyn ExecutionPlan> =
        Arc::new(TailExec::new(Arc::new(EmptyExec::new(schema.clone())), 3));
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<TailExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a TailExec"))?;
    assert_eq!(decoded.fetch(), 3);
    assert_eq!(decoded.schema(), schema);
    assert!(decoded.input().is::<EmptyExec>());
    Ok(())
}

#[test]
fn test_round_trip_lake_procedure_preserves_bound_call() -> Result<()> {
    use sail_common_datafusion::lakeprocedure::{
        LakeProcedure, LakeProcedureAccess, LakeProcedureCall, LakeProcedureInvocation,
        LakeProcedureInvocationId, LakeProcedureRootPlacement, LakeProcedureTarget,
    };
    use sail_iceberg::physical_plan::IcebergProcedureExec;

    let procedure = LakeProcedure {
        name: "mutate".to_string(),
        parameters: vec![],
        output: vec![],
        access: LakeProcedureAccess::MetadataCommit,
        target: LakeProcedureTarget::Catalog,
    };
    let call = LakeProcedureCall {
        invocation_id: LakeProcedureInvocationId("invocation-1".to_string()),
        catalog: "test".to_string(),
        namespace: vec!["system".to_string()],
        lake_source: "iceberg".to_string(),
        target: None,
        invocation: LakeProcedureInvocation {
            procedure: procedure.clone(),
            arguments: vec![],
        },
    };
    let implementation: Arc<dyn ExecutionPlan> = Arc::new(
        IcebergProcedureExec::try_new_from_serialized_table(call.clone(), "")?,
    );
    let plan: Arc<dyn ExecutionPlan> = Arc::new(LakeProcedureExec::try_new(
        call.clone(),
        implementation,
        LakeProcedureRootPlacement::Distributed,
    )?);

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<LakeProcedureExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a LakeProcedureExec"))?;

    assert_eq!(decoded.call(), &call);
    assert_eq!(decoded.schema(), procedure.schema());
    assert!(decoded.input().is::<IcebergProcedureExec>());
    assert_eq!(
        decoded.root_placement(),
        LakeProcedureRootPlacement::Distributed
    );

    let mut different_call = call.clone();
    different_call.invocation_id = LakeProcedureInvocationId("different-invocation".to_string());
    let implementation: Arc<dyn ExecutionPlan> = Arc::new(
        IcebergProcedureExec::try_new_from_serialized_table(different_call, "")?,
    );
    let plan: Arc<dyn ExecutionPlan> = Arc::new(LakeProcedureExec::try_new(
        call,
        implementation,
        LakeProcedureRootPlacement::Distributed,
    )?);
    let error = match try_encode_physical_plan(&codec, plan) {
        Err(error) => error.to_string(),
        Ok(_) => return plan_err!("mismatched procedure calls should not encode"),
    };
    assert!(error.contains("implementation call does not match its engine boundary"));
    Ok(())
}

#[test]
fn test_round_trip_delta_optimize_preserves_groups_and_snapshot() -> Result<()> {
    use sail_common_datafusion::lakeprocedure::{
        LakeProcedure, LakeProcedureAccess, LakeProcedureCall, LakeProcedureInvocation,
        LakeProcedureInvocationId, LakeProcedureTarget,
    };
    use sail_delta_lake::physical_plan::{
        DeltaMaintenanceExec, DeltaOptimizePlan, DeltaOptimizeRewriteExec, delta_action_schema,
    };

    let schema = delta_action_schema()?;
    let files = DataSourceExec::from_data_source(MemorySourceConfig::try_new(
        &[vec![], vec![], vec![], vec![]],
        schema.clone(),
        None,
    )?);
    let scan = Arc::new(
        DeltaScanByAddsExec::new(
            files,
            Url::parse("file:///tmp/optimize").map_err(|e| plan_datafusion_err!("{e}"))?,
            42,
            schema.clone(),
            schema,
            Default::default(),
            None,
            None,
            None,
            None,
            None,
        )
        .preserve_file_groups(),
    );
    let assignments = vec![vec![0, 2], vec![1, 3]];
    let rewrite = Arc::new(DeltaOptimizeRewriteExec::try_new(
        scan,
        assignments.clone(),
    )?);
    let call = LakeProcedureCall {
        invocation_id: LakeProcedureInvocationId("optimize-1".to_string()),
        catalog: "sail".to_string(),
        namespace: vec!["delta".to_string()],
        lake_source: "delta".to_string(),
        target: None,
        invocation: LakeProcedureInvocation {
            procedure: LakeProcedure {
                name: "optimize".to_string(),
                parameters: vec![],
                output: vec![],
                access: LakeProcedureAccess::MetadataCommit,
                target: LakeProcedureTarget::Catalog,
            },
            arguments: vec![],
        },
    };
    let plan = DeltaOptimizePlan {
        table_url: "file:///tmp/optimize".to_string(),
        table_id: "table-1".to_string(),
        version: 42,
        removed: vec![],
        considered: 0,
        optimized_partitions: 0,
        num_bins: 4,
        parallelism: 2,
    };
    let maintenance = DeltaMaintenanceExec::try_new(call.clone(), Default::default(), None)?
        .with_optimize(rewrite, plan)?;
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(maintenance))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let maintenance = decoded
        .downcast_ref::<DeltaMaintenanceExec>()
        .ok_or_else(|| plan_datafusion_err!("expected maintenance"))?;
    assert_eq!(maintenance.call(), &call);
    let plan = maintenance
        .optimize_plan()
        .ok_or_else(|| plan_datafusion_err!("missing optimize plan"))?;
    assert_eq!(plan.version, 42);
    assert_eq!(plan.table_id, "table-1");
    assert_eq!(plan.parallelism, 2);
    let rewrite = maintenance
        .input()
        .and_then(|input| input.downcast_ref::<DeltaOptimizeRewriteExec>())
        .ok_or_else(|| plan_datafusion_err!("expected rewrite"))?;
    assert_eq!(rewrite.assignments(), assignments);
    assert_eq!(
        rewrite.properties().output_partitioning().partition_count(),
        2
    );
    let scan = rewrite
        .input()
        .downcast_ref::<DeltaScanByAddsExec>()
        .ok_or_else(|| plan_datafusion_err!("expected scan"))?;
    assert!(scan.preserves_file_groups());
    assert_eq!(scan.version(), 42);
    assert_eq!(scan.properties().output_partitioning().partition_count(), 4);
    assert_eq!(scan.benefits_from_input_partitioning(), vec![false]);
    Ok(())
}

#[test]
fn test_round_trip_delta_discovery_preserves_state() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;

    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let table_url = Url::parse("file:///tmp/delta-table")
        .map_err(|e| plan_datafusion_err!("invalid test table URL: {e}"))?;
    let plan = Arc::new(DeltaDiscoveryExec::new(
        input,
        table_url.clone(),
        42,
        vec!["part".to_string()],
        true,
    )?);
    let expected_schema = plan.schema();

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let discovery = decoded
        .downcast_ref::<DeltaDiscoveryExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not DeltaDiscoveryExec"))?;

    assert_eq!(discovery.table_url(), &table_url);
    assert_eq!(discovery.version(), 42);
    assert_eq!(discovery.input_partition_columns(), &["part"]);
    assert!(discovery.input_partition_scan());
    assert_eq!(discovery.schema(), expected_schema);
    assert!(discovery.input().downcast_ref::<EmptyExec>().is_some());
    Ok(())
}

#[test]
fn test_round_trip_deletion_vector_rows_writer_preserves_operation_mode() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use sail_common_datafusion::datasource::OPERATION_COLUMN;

    let schema = Arc::new(Schema::new(vec![
        Field::new("path", DataType::Utf8, false),
        Field::new("row_index", DataType::Int64, false),
        Field::new(OPERATION_COLUMN, DataType::Int32, false),
    ]));
    let table_url = Url::parse("file:///tmp/delta-table")
        .map_err(|e| plan_datafusion_err!("invalid test table URL: {e}"))?;
    let codec = RemoteExecutionCodec;

    for operation_mode in [
        DeletionVectorRowOperationMode::Update,
        DeletionVectorRowOperationMode::Delete,
        DeletionVectorRowOperationMode::Mixed,
    ] {
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let adds_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let plan = Arc::new(DeletionVectorRowsWriterExec::new(
            input,
            adds_input,
            table_url.clone(),
            DeletionVectorRowsWriterConfig::new(
                "path",
                "row_index",
                operation_mode,
                42,
                None,
                None,
            ),
        )?);

        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
        let writer = decoded
            .downcast_ref::<DeletionVectorRowsWriterExec>()
            .ok_or_else(|| {
                plan_datafusion_err!("decoded plan is not DeletionVectorRowsWriterExec")
            })?;
        assert_eq!(writer.operation_mode(), operation_mode);
    }
    Ok(())
}

#[test]
fn test_decode_deletion_vector_rows_writer_rejects_missing_operation_mode() {
    assert!(super::delta::try_decode_deletion_vector_row_operation_mode(0).is_err());
    assert!(super::delta::try_decode_deletion_vector_row_operation_mode(i32::MAX).is_err());
}

#[test]
fn test_round_trip_recursive_query_preserves_output_schema() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;

    let static_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let output_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        true,
    )]));
    let static_term: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&static_schema)));
    let recursive_term: Arc<dyn ExecutionPlan> =
        Arc::new(EmptyExec::new(Arc::clone(&output_schema)));
    let plan = Arc::new(RecursiveQueryExec::try_new(
        "numbers".to_string(),
        Arc::clone(&output_schema),
        static_term,
        recursive_term,
        false,
    )?);

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let recursive_query = decoded
        .downcast_ref::<RecursiveQueryExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a RecursiveQueryExec"))?;

    assert_eq!(recursive_query.schema(), output_schema);
    assert_eq!(recursive_query.static_term().schema(), output_schema);
    assert_eq!(recursive_query.recursive_term().schema(), output_schema);
    Ok(())
}

#[test]
fn test_round_trip_input_file_metadata_source_preserves_projection() -> Result<()> {
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::physical_plan::FileGroup;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::ScalarFunctionExpr;
    use sail_common_datafusion::input_file::projection_references_input_file_metadata;

    let input_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let config_options = Arc::new(ConfigOptions::default());
    let input_file_name = Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(InputFileNameFunc::new())),
        vec![],
        input_schema.as_ref(),
        Arc::clone(&config_options),
    )?) as Arc<dyn PhysicalExpr>;
    let block_start = Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(InputFileBlockStartFunc::new())),
        vec![],
        input_schema.as_ref(),
        Arc::clone(&config_options),
    )?) as Arc<dyn PhysicalExpr>;
    let block_length = Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(InputFileBlockLengthFunc::new())),
        vec![],
        input_schema.as_ref(),
        config_options,
    )?) as Arc<dyn PhysicalExpr>;
    let projection = ProjectionExprs::new(vec![
        ProjectionExpr::new(input_file_name, "file_name"),
        ProjectionExpr::new(block_start, "block_start"),
        ProjectionExpr::new(block_length, "block_length"),
    ]);
    let parquet_source =
        Arc::new(ParquetSource::new(Arc::clone(&input_schema))) as Arc<dyn FileSource>;
    let metadata_source = Arc::new(InputFileMetadataSource::try_new_with_projection(
        parquet_source,
        projection,
    )?) as Arc<dyn FileSource>;
    let file_scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), metadata_source)
        .with_file_groups(vec![FileGroup::from(vec![])])
        .build();
    let scan = DataSourceExec::new(Arc::new(file_scan));
    let expected_schema = scan.schema();
    let plan = Arc::new(RemoteDataSourceExec::new(&scan)) as Arc<dyn ExecutionPlan>;

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let scan = decoded
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a DataSourceExec"))?;
    let config = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .ok_or_else(|| plan_datafusion_err!("decoded data source is not a file scan"))?;
    let source = config
        .file_source
        .downcast_ref::<InputFileMetadataSource>()
        .ok_or_else(|| plan_datafusion_err!("decoded file source lost metadata wrapper"))?;

    assert_eq!(decoded.schema(), expected_schema);
    assert_eq!(
        source
            .metadata_projection()
            .iter()
            .map(|expression| expression.alias.as_str())
            .collect::<Vec<_>>(),
        ["file_name", "block_start", "block_length"]
    );
    assert!(projection_references_input_file_metadata(
        source.metadata_projection()
    ));
    Ok(())
}

#[test]
fn test_round_trip_partitioned_top_k_preserves_window_fn_kind() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;

    let schema = Arc::new(Schema::new(vec![
        Field::new("partition", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let partition = Arc::new(Column::new("partition", 0)) as Arc<dyn PhysicalExpr>;
    let value = Arc::new(Column::new("value", 1)) as Arc<dyn PhysicalExpr>;
    let ordering = LexOrdering::new([
        PhysicalSortExpr::new_default(partition),
        PhysicalSortExpr::new_default(value),
    ])
    .ok_or_else(|| plan_datafusion_err!("expected non-empty top-k ordering"))?;
    let input: Arc<dyn ExecutionPlan> = Arc::new(sail_physical_plan::tail::TailExec::new(
        Arc::new(EmptyExec::new(schema)),
        10,
    ));
    let codec = RemoteExecutionCodec;

    for window_fn_kind in [WindowFnKind::RowNumber, WindowFnKind::Rank] {
        let plan = Arc::new(PartitionedTopKExec::try_new(
            Arc::clone(&input),
            ordering.clone(),
            1,
            3,
            window_fn_kind,
        )?);
        let bytes = try_encode_physical_plan(&codec, plan)?;
        use datafusion_proto::protobuf::PhysicalPlanNode;
        use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
        let message = try_decode_message::<PhysicalPlanNode>(&bytes)?;
        let Some(PhysicalPlanType::Extension(parent)) = message.physical_plan_type else {
            return plan_err!("expected a top-k extension");
        };
        let [input] = parent.inputs.as_slice() else {
            return plan_err!("expected one top-k input");
        };
        let Some(PhysicalPlanType::Extension(child)) = &input.physical_plan_type else {
            return plan_err!("expected a tail extension");
        };
        assert_eq!(child.plan_name.as_deref(), Some("sail.TailExec"));
        let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
        let decoded = decoded
            .downcast_ref::<PartitionedTopKExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a PartitionedTopKExec"))?;

        assert_eq!(decoded.fn_kind(), window_fn_kind);
        assert_eq!(decoded.partition_prefix_len(), 1);
        assert_eq!(decoded.fetch(), 3);
        assert_eq!(decoded.expr().len(), 2);
    }
    Ok(())
}

#[test]
fn test_decode_partitioned_top_k_rejects_invalid_window_fn_kind() -> Result<()> {
    let Err(unspecified) = RemoteExecutionCodec::try_decode_partitioned_top_k_window_fn_kind(
        r#gen::PartitionedTopKWindowFnKind::Unspecified as i32,
    ) else {
        return plan_err!("unspecified window function kind must be rejected");
    };
    assert!(unspecified.to_string().contains("unspecified"));

    let Err(invalid) = RemoteExecutionCodec::try_decode_partitioned_top_k_window_fn_kind(i32::MAX)
    else {
        return plan_err!("invalid window function kind must be rejected");
    };
    assert!(invalid.to_string().contains("invalid"));
    Ok(())
}

#[test]
fn test_round_trip_iceberg_writer_preserves_write_context() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;

    let input_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let table_url = Url::parse("file:///tmp/iceberg-codec-context/")
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let options = IcebergWriterExecOptions {
        write_data_path: Some("pinned-data".to_string()),
        snapshot_properties: std::collections::BTreeMap::from([
            ("run.id".to_string(), "CaseValue".to_string()),
            ("empty".to_string(), "".to_string()),
        ]),
        ..Default::default()
    };
    let write_context = sail_iceberg::physical_plan::prepare_iceberg_write_context(
        &table_url,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input_schema.as_ref(),
    )?;
    let expected_data_location = write_context.data_location.clone();
    let expected_snapshot_properties = options.snapshot_properties.clone();
    let plan: Arc<dyn ExecutionPlan> = Arc::new(IcebergWriterExec::new(
        Arc::new(EmptyExec::new(input_schema)),
        table_url,
        vec![],
        PhysicalSinkMode::Append,
        false,
        options,
        write_context,
    )?);

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let writer = decoded
        .downcast_ref::<IcebergWriterExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergWriterExec"))?;

    assert_eq!(
        writer.options().snapshot_properties,
        expected_snapshot_properties
    );
    assert!(writer.write_context().base_table.is_none());
    assert_eq!(writer.write_context().data_location, expected_data_location);
    assert!(writer.write_context().commit_writer_schema);
    assert!(writer.write_context().commit_writer_partition_spec);
    assert!(
        writer
            .write_context()
            .writer_schema
            .field_id_by_name("id")
            .is_some()
    );
    Ok(())
}

#[test]
fn test_round_trip_iceberg_copy_on_write_mode() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;
    use sail_common_datafusion::datasource::{
        MERGE_FILE_COLUMN, OPERATION_COLUMN, RowLevelWriteMode,
    };
    use sail_iceberg::physical_plan::IcebergBaseWriteContext;
    use sail_iceberg::spec::FormatVersion;

    let data_schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    let input_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(MERGE_FILE_COLUMN, DataType::Utf8, true),
        Field::new(OPERATION_COLUMN, DataType::Int32, false),
    ]));
    let table_url = Url::parse("file:///tmp/iceberg-cow-codec/")
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let options = IcebergWriterExecOptions::default();
    let mut write_context = sail_iceberg::physical_plan::prepare_iceberg_write_context(
        &table_url,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        &data_schema,
    )?;
    write_context.base_table = Some(IcebergBaseWriteContext {
        format_version: FormatVersion::V2,
        partition_specs: vec![],
        default_spec_id: 0,
        properties: Default::default(),
        last_column_id: 1,
        current_schema_id: 0,
        last_partition_id: 999,
        current_snapshot_id: Some(42),
    });
    write_context.operation = Some(sail_iceberg::operation_metrics::IcebergOperation::Merge);
    let plan = Arc::new(IcebergWriterExec::new_copy_on_write(
        Arc::new(EmptyExec::new(input_schema)),
        table_url,
        vec![],
        options,
        write_context,
    )?);
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let writer = decoded
        .downcast_ref::<IcebergWriterExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergWriterExec"))?;
    assert_eq!(
        writer.row_level_mode(),
        Some(RowLevelWriteMode::CopyOnWrite)
    );
    assert_eq!(
        writer.write_context().operation,
        Some(sail_iceberg::operation_metrics::IcebergOperation::Merge)
    );
    #[expect(deprecated)]
    let rebuilt = Arc::clone(&decoded).with_new_children(vec![Arc::clone(writer.input())])?;
    let rebuilt = rebuilt
        .downcast_ref::<IcebergWriterExec>()
        .ok_or_else(|| plan_datafusion_err!("rebuilt plan is not an IcebergWriterExec"))?;
    assert_eq!(
        rebuilt.write_context().operation,
        writer.write_context().operation
    );
    assert_eq!(
        writer
            .write_context()
            .base_table
            .as_ref()
            .and_then(|base| base.current_snapshot_id),
        Some(42)
    );
    Ok(())
}

#[test]
fn replacement_round_trip_preserves_catalog_base_and_history() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use sail_common_datafusion::catalog::{
        CatalogPartitionField, PartitionTransform, TableReplacement,
    };
    use sail_common_datafusion::uuid::{UUID_EXTENSION_NAME, UUID_METADATA_KEY};
    use sail_iceberg::operations::replacement::IcebergTableReplacement;
    let replacement: IcebergTableReplacement = serde_json::from_value(serde_json::json!({
        "catalog": TableReplacement {
        migration_backup: None,
            catalog_table: vec!["catalog".into(), "namespace".into(), "table".into()],
            authority: sail_common_datafusion::catalog::ReplacementAuthority::Path { catalog_generation: 11, database_generation: 22, table_generation: 33 },
            require_existing: true, existing: true,
            columns: vec![("id".into(), DataType::FixedSizeBinary(16), false,
                std::collections::BTreeMap::from([
                    (UUID_METADATA_KEY.into(), UUID_EXTENSION_NAME.into()),
                    ("custom".into(), "retained".into()),
                ]))],
            location: "file:///tmp/replacement-codec/".into(),
            format: "iceberg".into(),
            partition_by: vec![CatalogPartitionField { column: "id".into(), transform: Some(PartitionTransform::Identity) }],
            sort_by: vec![], properties: vec![("owner".into(), "test".into())],
            property_updates: vec![("owner".into(), "requested".into())], is_external: true,
        },
        "base_metadata_file": "tmp/replacement-codec/metadata/v7.metadata.json",
        // The captured base codec differs from the candidate properties.
        "base_codec": "Gzip",
        "metadata": serde_json::json!({
            "format-version":2, "table-uuid":"12345678-1234-1234-1234-123456789abc",
            "location":"file:///tmp/replacement-codec/", "last-sequence-number":8,
            "last-updated-ms":100, "last-column-id":5,"current-schema-id":2,
            "schemas":[{"type":"struct","schema-id":1,"fields":[{"id":1,"name":"old","required":false,"type":"int"}]},{"type":"struct","schema-id":2,"fields":[{"id":5,"name":"id","required":true,"type":"uuid"}]}],
            "partition-specs":[{"spec-id":3,"fields":[{"source-id":5,"field-id":1001,"name":"id","transform":"identity"}]}],
            "default-spec-id":3,"last-partition-id":1001,"current-snapshot-id":null,
            "snapshots":[{"snapshot-id":42,"sequence-number":8,"timestamp-ms":100,"manifest-list":"file:///tmp/old.avro","summary":{"operation":"append"},"schema-id":1}],
            "snapshot-log":[{"timestamp-ms":100,"snapshot-id":42}],
            "metadata-log":[{"timestamp-ms":90,"metadata-file":"file:///tmp/replacement-codec/metadata/v6.metadata.json"}],
            "refs":{"audit":{"snapshot-id":42,"type":"tag"}}
        }),
    })).map_err(|e| plan_datafusion_err!("{e}"))?;
    let mut cases = vec![replacement.clone()];
    for existing in [true, false] {
        use sail_common_datafusion::catalog::*;
        let mut rest = replacement.clone();
        rest.catalog.existing = existing;
        rest.catalog.require_existing = existing;
        rest.base_metadata_file = None;
        if !existing {
            rest.metadata.snapshots.clear();
            rest.metadata.snapshot_log.clear();
            rest.metadata.metadata_log.clear();
            rest.metadata.refs.clear();
        }
        let execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("rest".into()),
            rest.catalog.catalog_table.clone(),
            CatalogTableIdentity {
                table_id: rest.metadata.table_uuid.map(|uuid| uuid.to_string()),
                table_uri: Some(rest.metadata.location.clone()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        let metadata_json = serde_json::to_string(&rest.metadata)
            .map_err(|error| plan_datafusion_err!("{error}"))?;
        rest.catalog.authority = if existing {
            ReplacementAuthority::IcebergRestExisting {
                metadata_json,
                metadata_location: "s3://warehouse/table/metadata/catalog.json".into(),
                execution,
            }
        } else {
            ReplacementAuthority::IcebergRestStagedCreate {
                metadata_json,
                execution,
            }
        };
        cases.push(rest);
    }
    for replacement in cases {
        let expected =
            serde_json::to_value(&replacement).map_err(|e| plan_datafusion_err!("{e}"))?;
        assert_ne!(
            replacement.catalog.properties,
            replacement.catalog.property_updates
        );
        let serde_round_trip: IcebergTableReplacement =
            serde_json::from_value(expected.clone()).map_err(|e| plan_datafusion_err!("{e}"))?;
        assert_eq!(serde_round_trip.catalog, replacement.catalog);
        let plan = IcebergCommitExec::new(
            Arc::new(EmptyExec::new(Arc::new(Schema::empty()))),
            Url::parse("file:///tmp/replacement-codec/")
                .map_err(|e| plan_datafusion_err!("{e}"))?,
            None,
            SnapshotUpdateKind::Truncate,
        )
        .with_table_replacement(Some(replacement));
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, Arc::new(plan))?;
        let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
        let commit = decoded
            .downcast_ref::<IcebergCommitExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergCommitExec"))?;
        assert_eq!(
            serde_json::to_value(commit.table_replacement().ok_or_else(|| {
                plan_datafusion_err!("decoded commit is missing table replacement")
            })?)
            .map_err(|e| plan_datafusion_err!("{e}"))?,
            expected
        );
        assert_eq!(
            commit.properties().output_partitioning().partition_count(),
            1
        );
    }
    Ok(())
}

#[test]
fn test_round_trip_iceberg_commit_preserves_rewrite_intent() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;

    for expected_snapshot_id in [None, Some(None), Some(Some(42))] {
        for (kind, dynamic) in [
            (SnapshotUpdateKind::CopyOnWrite, true),
            (SnapshotUpdateKind::RowLevelRewrite, false),
            (SnapshotUpdateKind::Truncate, false),
            (SnapshotUpdateKind::RewriteDataFiles, false),
        ] {
            let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
            let plan: Arc<dyn ExecutionPlan> = Arc::new(
                IcebergCommitExec::new(
                    input,
                    Url::parse("file:///tmp/iceberg-commit-codec/")
                        .map_err(|error| plan_datafusion_err!("{error}"))?,
                    None,
                    kind,
                )
                .with_expected_snapshot_id(expected_snapshot_id)
                .with_dynamic_partition_overwrite(dynamic)
                .with_removed_data_file_paths(vec!["data/old.parquet".to_string()]),
            );

            let codec = RemoteExecutionCodec;
            let bytes = try_encode_physical_plan(&codec, plan)?;
            let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
            let commit = decoded
                .downcast_ref::<IcebergCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergCommitExec"))?;
            assert_eq!(commit.expected_snapshot_id(), expected_snapshot_id);
            assert_eq!(commit.snapshot_update_kind(), kind);
            assert_eq!(commit.dynamic_partition_overwrite(), dynamic);
            assert_eq!(commit.removed_data_file_paths(), &["data/old.parquet"]);
        }
    }
    Ok(())
}

#[test]
fn test_commit_output_round_trip_and_reconstruction() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
    use sail_delta_lake::physical_plan::DeltaCommitContext;
    use sail_iceberg::physical_plan::commit::commit_exec::CommitOutput;

    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let url =
        Url::parse("file:///tmp/command-output-codec/").map_err(|e| plan_datafusion_err!("{e}"))?;
    let codec = RemoteExecutionCodec;
    for output in [
        CommandOutput::Empty,
        CommandOutput::Count,
        CommandOutput::AffectedRows,
        CommandOutput::MergeRows,
    ] {
        let delta: Arc<dyn ExecutionPlan> = Arc::new(
            DeltaCommitExec::new(
                input.clone(),
                url.clone(),
                vec![],
                true,
                input.schema(),
                PhysicalSinkMode::Append,
                None,
                DeltaCommitContext::default(),
                None,
            )
            .with_output(output),
        );
        let rebuilt = delta.replace_children(
            vec![input.clone()],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let bytes = try_encode_physical_plan(&codec, rebuilt)?;
        let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
        assert_eq!(decoded.schema(), output.schema());
        assert_eq!(
            decoded
                .downcast_ref::<DeltaCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("expected Delta commit"))?
                .output(),
            output
        );
    }
    for output in [CommandOutput::Empty, CommandOutput::Count] {
        let iceberg: Arc<dyn ExecutionPlan> = Arc::new(
            IcebergCommitExec::new(
                input.clone(),
                url.clone(),
                None,
                SnapshotUpdateKind::RowDelta,
            )
            .with_output(output),
        );
        let rebuilt = iceberg.replace_children(
            vec![input.clone()],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let bytes = try_encode_physical_plan(&codec, rebuilt)?;
        let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
        assert_eq!(decoded.schema(), output.schema());
        assert_eq!(
            decoded
                .downcast_ref::<IcebergCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("expected Iceberg commit"))?
                .output(),
            &CommitOutput::Command(output)
        );
    }
    let rewrite: Arc<dyn ExecutionPlan> = Arc::new(
        IcebergCommitExec::new(
            input.clone(),
            url,
            None,
            SnapshotUpdateKind::RewriteDataFiles,
        )
        .with_rewrite_data_files_output(input.schema(), 3, 42, Some(7)),
    );
    let rebuilt = rewrite.replace_children(
        vec![input],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    let bytes = try_encode_physical_plan(&codec, rebuilt)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    assert_eq!(
        decoded
            .downcast_ref::<IcebergCommitExec>()
            .ok_or_else(|| plan_datafusion_err!("expected Iceberg commit"))?
            .output(),
        &CommitOutput::RewriteDataFiles {
            rewritten_data_files_count: 3,
            rewritten_bytes_count: 42,
            starting_sequence_number: Some(7),
        }
    );
    assert!(super::lakehouse::try_decode_command_output(0).is_err());
    assert!(super::lakehouse::try_decode_command_output(99).is_err());
    Ok(())
}

#[test]
fn test_round_trip_iceberg_equality_delete_writer_preserves_write_context() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;
    use sail_iceberg::IcebergBaseWriteContext;
    use sail_iceberg::spec::FormatVersion;

    let input_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let table_url = Url::parse("file:///tmp/iceberg-equality-codec-context/")
        .map_err(|error| plan_datafusion_err!("{error}"))?;
    let options = IcebergWriterExecOptions::default();
    let mut write_context = sail_iceberg::physical_plan::prepare_iceberg_write_context(
        &table_url,
        None,
        &options,
        &[],
        &PhysicalSinkMode::Append,
        input_schema.as_ref(),
    )?;
    let writer_partition_spec = write_context
        .writer_partition_spec
        .clone()
        .ok_or_else(|| plan_datafusion_err!("missing writer partition spec"))?;
    write_context.base_table = Some(IcebergBaseWriteContext {
        format_version: FormatVersion::V2,
        partition_specs: vec![writer_partition_spec],
        default_spec_id: 0,
        properties: HashMap::new(),
        last_column_id: 1,
        current_schema_id: 0,
        last_partition_id: 999,
        current_snapshot_id: Some(7),
    });
    write_context.commit_writer_schema = false;
    write_context.commit_writer_partition_spec = false;
    let plan: Arc<dyn ExecutionPlan> = Arc::new(IcebergEqualityDeleteWriterExec::new(
        Arc::new(EmptyExec::new(input_schema)),
        table_url,
        vec![],
        None,
        None,
        write_context,
        None,
    )?);

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, plan)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let writer = decoded
        .downcast_ref::<IcebergEqualityDeleteWriterExec>()
        .ok_or_else(|| {
            plan_datafusion_err!("decoded plan is not an IcebergEqualityDeleteWriterExec")
        })?;

    let base_table = writer
        .write_context()
        .base_table
        .as_ref()
        .ok_or_else(|| plan_datafusion_err!("missing decoded base table context"))?;
    assert_eq!(base_table.current_snapshot_id, Some(7));
    assert!(!writer.write_context().commit_writer_schema);
    assert!(!writer.write_context().commit_writer_partition_spec);
    assert_eq!(
        writer.write_context().data_location,
        "file:///tmp/iceberg-equality-codec-context/data/"
    );
    Ok(())
}

#[test]
fn test_decode_iceberg_writer_rejects_missing_write_context() -> Result<()> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::empty::EmptyExec;

    use crate::proto::converter::RemotePhysicalProtoConverter;

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let codec = RemoteExecutionCodec;
    let input = try_encode_physical_plan(&codec, Arc::new(EmptyExec::new(schema)))?;
    let sink_mode = super::lakehouse::try_encode_physical_sink_mode(&PhysicalSinkMode::Append)?;
    let node = ExtendedPhysicalPlanNode {
        node_kind: Some(NodeKind::IcebergWriter(r#gen::IcebergWriterExecNode {
            input,
            table_url: "file:///tmp/missing-iceberg-context/".to_string(),
            partition_columns: vec![],
            sink_mode: Some(sink_mode),
            table_exists: false,
            options: String::new(),
            lakehouse_table_json: String::new(),
            row_level_mode: None,
            write_context_json: String::new(),
        })),
    };

    let converter = RemotePhysicalProtoConverter::default();
    let error = match codec.try_decode(
        &node.encode_to_vec(),
        &[],
        &registered_task_context()?,
        &converter,
    ) {
        Ok(_) => return plan_err!("missing Iceberg write context should be rejected"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("Missing write_context"));
    Ok(())
}

#[test]
fn test_struct_field_matching_proto_round_trip_and_default() -> Result<()> {
    for mode in [
        StructFieldMatching::Name,
        StructFieldMatching::CaseInsensitiveName,
        StructFieldMatching::PhysicalName,
        StructFieldMatching::FieldId,
    ] {
        let encoded = super::schema_evolution::try_encode_struct_field_matching(mode);
        assert_eq!(
            super::schema_evolution::try_decode_struct_field_matching(encoded)?,
            mode
        );
    }

    assert_eq!(
        super::schema_evolution::try_decode_struct_field_matching(
            r#gen::CastColumnExprNode::default().struct_field_matching,
        )?,
        StructFieldMatching::Name
    );
    assert!(super::schema_evolution::try_decode_struct_field_matching(i32::MAX).is_err());

    for mode in [
        SchemaEvolutionCastMode::Strict,
        SchemaEvolutionCastMode::RelaxedTimezone,
        SchemaEvolutionCastMode::Parquet,
    ] {
        let encoded = super::schema_evolution::try_encode_schema_evolution_cast_mode(mode);
        assert_eq!(
            super::schema_evolution::try_decode_schema_evolution_cast_mode(encoded)?,
            mode
        );
    }
    assert!(super::schema_evolution::try_decode_schema_evolution_cast_mode(i32::MAX).is_err());
    Ok(())
}

#[test]
fn test_parquet_codec_probe_preserves_schema_evolution_modes() -> Result<()> {
    let table_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));

    for matching in [
        StructFieldMatching::Name,
        StructFieldMatching::CaseInsensitiveName,
        StructFieldMatching::PhysicalName,
        StructFieldMatching::FieldId,
    ] {
        for cast_mode in [
            SchemaEvolutionCastMode::Strict,
            SchemaEvolutionCastMode::RelaxedTimezone,
            SchemaEvolutionCastMode::Parquet,
        ] {
            let adapter_factory =
                SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::with_cast_mode(
                    matching, cast_mode,
                );
            let parquet_source = Arc::new(ParquetSource::new(Arc::clone(&table_schema)));
            let file_scan = FileScanConfigBuilder::new(
                datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
                parquet_source,
            )
            .with_expr_adapter(Some(Arc::new(adapter_factory)))
            .build();

            assert_eq!(
                RemoteExecutionCodec::parquet_schema_evolution_modes(&file_scan)?,
                (matching, cast_mode)
            );
        }
    }
    Ok(())
}

#[test]
fn test_round_trip_csv_source_preserves_sail_source_and_options() -> Result<()> {
    let table_schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
    let csv_options = CsvOptions {
        has_header: Some(false),
        delimiter: b'|',
        quote: b'\'',
        terminator: Some(b';'),
        escape: Some(b'\\'),
        double_quote: Some(false),
        newlines_in_values: Some(true),
        compression_level: Some(7),
        schema_infer_max_rec: Some(123),
        date_format: Some("yyyy-MM-dd".to_string()),
        null_regex: Some("^(NULL|-)$".to_string()),
        comment: Some(b'#'),
        truncated_rows: Some(true),
        ignore_leading_whitespace: Some(true),
        ignore_trailing_whitespace: Some(true),
        ..Default::default()
    };
    let mut expected_options = csv_options.clone();
    expected_options.compression = CompressionTypeVariant::GZIP;
    let source = Arc::new(CsvSource::new(table_schema).with_csv_options(csv_options));
    let file_scan = FileScanConfigBuilder::new(
        datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
        source,
    )
    .with_file_compression_type(FileCompressionType::GZIP)
    .build();
    let plan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
    let codec = RemoteExecutionCodec;

    let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a data source"))?;
    let (file_scan, csv_source) = decoded
        .downcast_to_file_source::<CsvSource>()
        .ok_or_else(|| plan_datafusion_err!("decoded file source is not Sail CSV"))?;

    assert_eq!(file_scan.file_compression_type, FileCompressionType::GZIP);
    assert_eq!(csv_source.options(), &expected_options);
    Ok(())
}

#[test]
fn test_remote_plan_round_trip_preserves_arrow_and_avro_struct_field_matching() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let codec = RemoteExecutionCodec;

    for matching in [
        StructFieldMatching::Name,
        StructFieldMatching::CaseInsensitiveName,
    ] {
        let arrow_source = Arc::new(
            ArrowSource::new_file_source(Arc::clone(&schema)).with_field_matching(matching),
        );
        let arrow_scan = FileScanConfigBuilder::new(
            datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
            arrow_source,
        )
        .build();
        let arrow_plan = DataSourceExec::from_data_source(arrow_scan) as Arc<dyn ExecutionPlan>;
        let arrow_bytes = crate::proto::encode_remote_physical_plan(&codec, arrow_plan)?;
        let decoded_arrow = crate::proto::decode_remote_physical_plan(
            &registered_task_context()?,
            &codec,
            &arrow_bytes,
        )?;
        let decoded_arrow = decoded_arrow
            .downcast_ref::<DataSourceExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a data source"))?;
        let (_, decoded_arrow_source) = decoded_arrow
            .downcast_to_file_source::<ArrowSource>()
            .ok_or_else(|| plan_datafusion_err!("decoded file source is not Sail Arrow"))?;
        assert_eq!(decoded_arrow_source.field_matching(), matching);

        let avro_source =
            Arc::new(AvroSource::new(Arc::clone(&schema)).with_field_matching(matching));
        let avro_scan = FileScanConfigBuilder::new(
            datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
            avro_source,
        )
        .build();
        let avro_plan = DataSourceExec::from_data_source(avro_scan) as Arc<dyn ExecutionPlan>;
        let avro_bytes = crate::proto::encode_remote_physical_plan(&codec, avro_plan)?;
        let decoded_avro = crate::proto::decode_remote_physical_plan(
            &registered_task_context()?,
            &codec,
            &avro_bytes,
        )?;
        let decoded_avro = decoded_avro
            .downcast_ref::<DataSourceExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a data source"))?;
        let (_, decoded_avro_source) = decoded_avro
            .downcast_to_file_source::<AvroSource>()
            .ok_or_else(|| plan_datafusion_err!("decoded file source is not Sail Avro"))?;
        assert_eq!(decoded_avro_source.field_matching(), matching);
    }

    Ok(())
}

#[test]
fn test_remote_plan_round_trip_preserves_task_local_dynamic_filter_state() -> Result<()> {
    use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};
    use datafusion::physical_plan::filter::FilterExec;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("value", 0)) as Arc<dyn PhysicalExpr>],
        lit(true),
    )) as Arc<dyn PhysicalExpr>;
    let parquet_source = Arc::new(
        ParquetSource::new(Arc::clone(&schema)).with_predicate(Arc::clone(&dynamic_filter)),
    );
    let file_scan = FileScanConfigBuilder::new(
        datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
        parquet_source,
    )
    .build();
    let scan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
    let plan =
        Arc::new(FilterExec::try_new(Arc::clone(&dynamic_filter), scan)?) as Arc<dyn ExecutionPlan>;

    let codec = RemoteExecutionCodec;
    let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let filter = decoded
        .downcast_ref::<FilterExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a filter"))?;
    let scan = filter
        .input()
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded filter input is not a data source"))?;
    let (_, parquet_source) = scan
        .downcast_to_file_source::<ParquetSource>()
        .ok_or_else(|| plan_datafusion_err!("decoded data source is not Parquet"))?;
    let scan_filter = parquet_source
        .filter()
        .ok_or_else(|| plan_datafusion_err!("decoded Parquet source has no predicate"))?;

    let outer_filter = filter
        .predicate()
        .downcast_ref::<DynamicFilterPhysicalExpr>()
        .ok_or_else(|| plan_datafusion_err!("outer predicate is not a dynamic filter"))?;
    let scan_filter = scan_filter
        .downcast_ref::<DynamicFilterPhysicalExpr>()
        .ok_or_else(|| plan_datafusion_err!("scan predicate is not a dynamic filter"))?;
    assert_eq!(outer_filter.expression_id(), scan_filter.expression_id());

    let generation = scan_filter.snapshot_generation();
    outer_filter.update(lit(false))?;
    assert_eq!(scan_filter.snapshot_generation(), generation + 1);
    assert_eq!(
        format!("{:?}", scan_filter.current()?),
        format!("{:?}", lit(false))
    );
    Ok(())
}

#[test]
fn test_round_trip_schema_evolution_default_preserves_nested_fields() -> Result<()> {
    use datafusion::arrow::array::{Int64Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use sail_common_datafusion::schema_evolution::{
        FIELD_DEFAULT_METADATA_KEY, encode_field_default,
    };

    let element = Arc::new(Field::new("element", DataType::Int64, true).with_metadata(
        HashMap::from([("PARQUET:field_id".to_string(), "2".to_string())]),
    ));
    let array = Arc::new(ListArray::new(
        element.clone(),
        OffsetBuffer::new(vec![0, 2].into()),
        Arc::new(Int64Array::from(vec![7, 9])),
        None,
    ));
    let field = Arc::new(
        Field::new("values", DataType::List(element), true).with_metadata(HashMap::from([(
            FIELD_DEFAULT_METADATA_KEY.to_string(),
            encode_field_default(&ScalarValue::List(array))?,
        )])),
    );
    let expression =
        Arc::new(SchemaEvolutionDefaultExpr::try_new(field.clone())?) as Arc<dyn PhysicalExpr>;
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    let decoded = round_trip_expr(&expression, &schema)?;
    assert_eq!(decoded.return_field(&schema)?, field);
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )?;
    assert_eq!(
        decoded.evaluate(&batch)?.into_array(2)?.to_data(),
        expression.evaluate(&batch)?.into_array(2)?.to_data()
    );
    Ok(())
}

#[test]
fn test_round_trip_parquet_virtual_row_positions() -> Result<()> {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::FileGroup;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::parquet::arrow::RowNumber;

    let file_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let position =
        Arc::new(Field::new("position", DataType::Int64, false).with_extension_type(RowNumber));
    let table_schema = TableSchema::builder(file_schema.clone())
        .with_table_partition_cols(vec![Arc::new(Field::new("part", DataType::Int32, false))])
        .with_virtual_columns(vec![position.clone()])
        .build();
    let mut file = PartitionedFile::new("unused.parquet", 0);
    file.partition_values = vec![ScalarValue::Int32(Some(3))];
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::local_filesystem(),
        Arc::new(ParquetSource::new(table_schema)),
    )
    .with_file_groups(vec![FileGroup::from(vec![file])])
    .with_projection_indices(Some(vec![2, 0, 1]))?
    .build();
    let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let codec = RemoteExecutionCodec;
    let bytes = crate::proto::encode_remote_physical_plan(&codec, Arc::clone(&plan))?;
    let decoded =
        crate::proto::decode_remote_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    assert_eq!(decoded.schema(), plan.schema());
    let scan = decoded
        .downcast_ref::<DataSourceExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet scan"))?;
    let config = scan
        .data_source()
        .downcast_ref::<FileScanConfig>()
        .ok_or_else(|| plan_datafusion_err!("decoded source is not a file scan"))?;
    let schema = config.file_source.table_schema();
    assert_eq!(schema.file_schema(), &file_schema);
    assert_eq!(schema.virtual_columns().as_ref(), &[position]);
    assert_eq!(schema.table_partition_cols()[0].name(), "part");
    assert_eq!(
        config.file_groups[0].files()[0].partition_values,
        vec![ScalarValue::Int32(Some(3))]
    );
    let converter = crate::proto::converter::RemotePhysicalProtoConverter::default();
    let mut bytes = Vec::new();
    let remote = Arc::new(RemoteDataSourceExec::new(
        plan.downcast_ref::<DataSourceExec>()
            .ok_or_else(|| plan_datafusion_err!("original plan is not a Parquet scan"))?,
    ));
    codec.try_encode(remote, &mut bytes, &converter)?;
    let mut node = try_decode_message::<ExtendedPhysicalPlanNode>(&bytes)?;
    let Some(NodeKind::Parquet(parquet)) = node.node_kind.as_mut() else {
        return plan_err!("Expected Parquet codec node");
    };
    parquet
        .virtual_columns
        .push(parquet.virtual_columns[0].clone());
    assert!(
        codec
            .try_decode(
                &node.encode_to_vec(),
                &[],
                &registered_task_context()?,
                &converter
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_round_trip_iceberg_merge_lineage() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use sail_iceberg::physical_plan::RowLineage;

    for first_row_id in [None, Some(123)] {
        let input = Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("_row_id", DataType::Int64, true),
            Field::new("_last_updated_sequence_number", DataType::Int64, true),
            Field::new("position", DataType::Int64, false)
                .with_extension_type(datafusion::parquet::arrow::RowNumber),
        ]))));
        let plan = IcebergMergeMetadataExec::try_new(
            input,
            "file:///tmp/data.parquet".to_string(),
            0,
            "[]".to_string(),
            Some("__file".to_string()),
            Some("__position".to_string()),
            Some(RowLineage {
                first_row_id,
                data_sequence_number: 7,
            }),
        )?;
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, Arc::new(plan))?;
        let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
        let decoded = decoded
            .downcast_ref::<IcebergMergeMetadataExec>()
            .ok_or_else(|| plan_datafusion_err!("Expected merge metadata"))?;
        let lineage = decoded
            .row_lineage()
            .ok_or_else(|| plan_datafusion_err!("Missing row lineage"))?;
        assert_eq!(lineage.first_row_id, first_row_id);
        assert_eq!(lineage.data_sequence_number, 7);
    }
    Ok(())
}

#[test]
fn test_round_trip_schema_evolution_cast_preserves_cast_mode() -> Result<()> {
    let input_field = Arc::new(Field::new(
        "event_time",
        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        true,
    ));
    let target_field = Arc::new(Field::new(
        "event_time",
        DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from("America/Los_Angeles")),
        ),
        true,
    ));
    let input_schema = Arc::new(Schema::new(vec![Arc::clone(&input_field)]));
    let expression = Arc::new(SchemaEvolutionCastColumnExpr::new_relaxed_timezone(
        Arc::new(Column::new("event_time", 0)),
        input_field,
        target_field,
        None,
        StructFieldMatching::PhysicalName,
    )) as Arc<dyn PhysicalExpr>;

    let decoded = round_trip_expr(&expression, input_schema.as_ref())?;
    let decoded = decoded
        .downcast_ref::<SchemaEvolutionCastColumnExpr>()
        .ok_or_else(|| plan_datafusion_err!("decoded expression is not a schema cast"))?;

    assert_eq!(decoded.matching(), StructFieldMatching::PhysicalName);
    assert_eq!(
        decoded.cast_mode(),
        SchemaEvolutionCastMode::RelaxedTimezone
    );
    Ok(())
}

#[test]
fn test_round_trip_iceberg_partition_transform_expr() -> Result<()> {
    use datafusion::arrow::array::TimestampMicrosecondArray;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "event_time",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        true,
    )]));
    let expression = Arc::new(IcebergPartitionTransformExpr::new(
        Arc::new(Column::new("event_time", 0)),
        IcebergTransform::Day,
    )) as Arc<dyn PhysicalExpr>;

    use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
    use datafusion_proto::protobuf::PhysicalExprNode;
    use datafusion_proto::protobuf::physical_expr_node::ExprType;

    let codec = DefaultPhysicalExtensionCodec {};
    let bytes = try_encode_physical_expr(&codec, &expression)?;
    let mut message = try_decode_message::<PhysicalExprNode>(&bytes)?;
    let Some(ExprType::Extension(ext)) = &mut message.expr_type else {
        return plan_err!("expected an extension expression");
    };
    assert_eq!(
        ext.expr_name.as_deref(),
        Some("sail.IcebergPartitionTransformExpr")
    );
    assert_eq!(ext.inputs.len(), 1);
    let ctx = registered_task_context()?;
    let decoded = try_decode_physical_expr(&ctx, &codec, &bytes, &schema)?;
    ext.expr_name = Some("sail.SchemaEvolutionDefaultExpr".to_string());
    let Err(error) = try_decode_physical_expr(
        &ctx,
        &RemoteExecutionCodec,
        &message.encode_to_vec(),
        &schema,
    ) else {
        return plan_err!("a named decoder accepted another expression's payload");
    };
    assert!(error.to_string().contains("wrong payload"), "{error}");
    let transform = decoded
        .downcast_ref::<IcebergPartitionTransformExpr>()
        .ok_or_else(|| {
            plan_datafusion_err!("decoded expression is not an Iceberg partition transform")
        })?;
    assert_eq!(transform.transform(), IcebergTransform::Day);
    let input = transform
        .input()
        .downcast_ref::<Column>()
        .ok_or_else(|| plan_datafusion_err!("transform input is not a column"))?;
    assert_eq!(input.name(), "event_time");
    assert_eq!(input.index(), 0);
    assert_same_result(
        &expression,
        &decoded,
        schema,
        vec![Arc::new(TimestampMicrosecondArray::from(vec![
            Some(0),
            Some(86_400_000_000),
            None,
        ]))],
    )
}

#[test]
fn test_reject_unknown_iceberg_partition_transform_expr() -> Result<()> {
    let node = ExtendedPhysicalExprNode {
        expr_kind: Some(ExprKind::IcebergPartitionTransform(
            IcebergPartitionTransformExprNode {
                transform: "future-transform".to_string(),
            },
        )),
    };
    let mut buf = Vec::new();
    node.encode(&mut buf)
        .map_err(|error| plan_datafusion_err!("failed to encode test expression: {error}"))?;
    let input = Arc::new(Column::new("value", 0)) as Arc<dyn PhysicalExpr>;
    let schema = Schema::empty();
    let context = UnusedPhysicalExprCodecContext;
    let decode_context = PhysicalExprDecodeCtx::new(&schema, &context);

    assert!(
        RemoteExecutionCodec
            .try_decode_expr(&buf, &[input], &decode_context)
            .is_err()
    );

    let unknown = Arc::new(IcebergPartitionTransformExpr::new(
        Arc::new(Column::new("value", 0)),
        IcebergTransform::Unknown,
    )) as Arc<dyn PhysicalExpr>;
    let encode_context = PhysicalExprEncodeCtx::new(&context);
    assert!(
        RemoteExecutionCodec
            .try_encode_expr(&unknown, &mut Vec::new(), &encode_context)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_round_trip_spark_variant_explode_helper_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VariantExplodeUdf::new()))?;

    assert!(
        decoded
            .inner()
            .downcast_ref::<VariantExplodeUdf>()
            .is_some()
    );
    assert_eq!(decoded.name(), "spark_variant_explode");

    Ok(())
}

#[test]
fn test_round_trip_input_file_name_expression_udfs() -> Result<()> {
    let input_file_name = round_trip_udf(ScalarUDF::from(InputFileNameFunc::new()))?;
    downcast_udf::<InputFileNameFunc>(&input_file_name, "InputFileNameFunc")?;

    let block_start = round_trip_udf(ScalarUDF::from(InputFileBlockStartFunc::new()))?;
    downcast_udf::<InputFileBlockStartFunc>(&block_start, "InputFileBlockStartFunc")?;

    let block_length = round_trip_udf(ScalarUDF::from(InputFileBlockLengthFunc::new()))?;
    downcast_udf::<InputFileBlockLengthFunc>(&block_length, "InputFileBlockLengthFunc")?;

    let coalesce = round_trip_udf(ScalarUDF::from(CoalesceFunc::new()))?;
    downcast_udf::<CoalesceFunc>(&coalesce, "CoalesceFunc")?;
    Ok(())
}

#[test]
fn test_round_trip_collection_element_and_map_entry_udfs() -> Result<()> {
    for function in [CollectionElement::array(), CollectionElement::map()] {
        let name = function.name().to_string();
        let decoded = round_trip_udf(ScalarUDF::from(function))?;
        downcast_udf::<CollectionElement>(&decoded, "CollectionElement")?;
        assert_eq!(decoded.name(), name);
    }
    let decoded = round_trip_udf(ScalarUDF::from(MapExplodeEntry::default()))?;
    downcast_udf::<MapExplodeEntry>(&decoded, "MapExplodeEntry")?;
    assert_eq!(decoded.name(), "map_explode_entry");
    Ok(())
}

#[test]
fn test_round_trip_delta_path_key_udf() -> Result<()> {
    use datafusion::common::config::ConfigOptions;
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::expressions::Literal;

    let decoded = round_trip_udf(ScalarUDF::from(DeltaPathKey::default()))?;
    downcast_udf::<DeltaPathKey>(&decoded, "DeltaPathKey")?;
    let schema = Arc::new(Schema::empty());
    let expression = ScalarFunctionExpr::try_new(
        decoded,
        vec![Arc::new(Literal::new(ScalarValue::Utf8(Some(
            "café/%c3%a9/%252f".to_string(),
        ))))],
        schema.as_ref(),
        Arc::new(ConfigOptions::default()),
    )?;
    let result = expression
        .evaluate(&RecordBatch::new_empty(schema))?
        .into_array(1)?;
    assert_eq!(
        ScalarValue::try_from_array(result.as_ref(), 0)?,
        ScalarValue::Utf8(Some("café/%C3%A9/%252f".to_string())),
    );
    Ok(())
}

#[test]
fn test_round_trip_correlation_cast_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(CorrelationCast::new()))?;
    downcast_udf::<CorrelationCast>(&decoded, "CorrelationCast")?;
    assert_eq!(decoded.name(), "correlation_cast");
    Ok(())
}

#[test]
fn test_round_trip_mixed_numeric_udfs() -> Result<()> {
    for (operator, name) in [
        (
            datafusion::logical_expr::Operator::Plus,
            "mixed_numeric_add",
        ),
        (
            datafusion::logical_expr::Operator::Minus,
            "mixed_numeric_subtract",
        ),
        (
            datafusion::logical_expr::Operator::Multiply,
            "mixed_numeric_multiply",
        ),
    ] {
        let function = MixedNumeric::new(operator).ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("unsupported arithmetic test operator")
        })?;
        let decoded = round_trip_udf(ScalarUDF::from(function))?;
        downcast_udf::<MixedNumeric>(&decoded, "MixedNumeric")?;
        assert_eq!(decoded.name(), name);
    }
    Ok(())
}

#[test]
fn test_round_trip_normalize_float_keys_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(NormalizeFloatKeys::new()))?;
    downcast_udf::<NormalizeFloatKeys>(&decoded, "NormalizeFloatKeys")?;
    assert_eq!(decoded.name(), "normalize_float_keys");
    let decoded = round_trip_udf(ScalarUDF::from(NormalizeFloatKeys::nan_and_zero()))?;
    let decoded = downcast_udf::<NormalizeFloatKeys>(&decoded, "NormalizeFloatKeys")?;
    assert_eq!(decoded, &NormalizeFloatKeys::nan_and_zero());
    Ok(())
}

#[test]
fn test_round_trip_spark_order_key_udf() -> Result<()> {
    for descending in [false, true] {
        let decoded = round_trip_udf(ScalarUDF::from(SparkOrderKey::new(descending)))?;
        let decoded = downcast_udf::<SparkOrderKey>(&decoded, "SparkOrderKey")?;
        assert_eq!(decoded, &SparkOrderKey::new(descending));
    }
    Ok(())
}

#[test]
fn test_round_trip_spark_cast_string_to_int32_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(CastStringToInt32::new()))?;

    downcast_udf::<CastStringToInt32>(&decoded, "SparkCastStringToInt32")?;
    assert_eq!(decoded.name(), "spark_cast_string_to_int32");

    Ok(())
}

#[test]
fn test_round_trip_vector_inner_product_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorInnerProduct::new()))?;

    assert!(
        decoded
            .inner()
            .downcast_ref::<VectorInnerProduct>()
            .is_some()
    );
    assert_eq!(decoded.name(), "vector_inner_product");

    Ok(())
}

#[test]
fn test_round_trip_vector_cosine_similarity_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorCosineSimilarity::new()))?;

    assert!(
        decoded
            .inner()
            .downcast_ref::<VectorCosineSimilarity>()
            .is_some()
    );
    assert_eq!(decoded.name(), "vector_cosine_similarity");

    Ok(())
}

#[test]
fn test_round_trip_vector_l2_distance_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorL2Distance::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorL2Distance>().is_some());
    assert_eq!(decoded.name(), "vector_l2_distance");

    Ok(())
}

#[test]
fn test_round_trip_vector_norm_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorNorm::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorNorm>().is_some());
    assert_eq!(decoded.name(), "vector_norm");

    Ok(())
}

#[test]
fn test_round_trip_vector_normalize_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(VectorNormalize::new()))?;

    assert!(decoded.inner().downcast_ref::<VectorNormalize>().is_some());
    assert_eq!(decoded.name(), "vector_normalize");

    Ok(())
}

#[test]
fn test_round_trip_datetime_udfs_preserves_implementation() -> Result<()> {
    for udf in [
        ScalarUDF::from(DatePart::new()),
        ScalarUDF::from(DatePartFunc::new()),
        ScalarUDF::from(IntegerDatePart::new()),
        ScalarUDF::from(DateTrunc::new()),
        ScalarUDF::from(DateTruncFunc::new()),
    ] {
        let decoded = round_trip_udf(udf.clone())?;
        assert_eq!(decoded.name(), udf.name());
        assert_eq!(
            decoded.inner().is::<DatePart>(),
            udf.inner().is::<DatePart>()
        );
        assert_eq!(
            decoded.inner().is::<DatePartFunc>(),
            udf.inner().is::<DatePartFunc>()
        );
        assert_eq!(
            decoded.inner().is::<IntegerDatePart>(),
            udf.inner().is::<IntegerDatePart>()
        );
        assert_eq!(
            decoded.inner().is::<DateTrunc>(),
            udf.inner().is::<DateTrunc>()
        );
        assert_eq!(
            decoded.inner().is::<DateTruncFunc>(),
            udf.inner().is::<DateTruncFunc>()
        );
    }

    Ok(())
}

#[test]
fn test_round_trip_spark_first_last_value_udwf() -> Result<()> {
    let decoded = round_trip_udwf(WindowUDF::from(FirstLastValue::first(true)))?;
    let func = decoded
        .inner()
        .downcast_ref::<FirstLastValue>()
        .ok_or_else(|| plan_datafusion_err!("decoded UDWF is not SparkFirstLastValue"))?;
    assert_eq!(decoded.name(), "first_value");
    assert_eq!(func.kind(), FirstLastValueKind::First);
    assert!(func.ignore_nulls());

    let decoded = round_trip_udwf(WindowUDF::from(FirstLastValue::last(true)))?;
    let func = decoded
        .inner()
        .downcast_ref::<FirstLastValue>()
        .ok_or_else(|| plan_datafusion_err!("decoded UDWF is not SparkFirstLastValue"))?;
    assert_eq!(decoded.name(), "last_value");
    assert_eq!(func.kind(), FirstLastValueKind::Last);
    assert!(func.ignore_nulls());

    Ok(())
}

#[test]
fn test_round_trip_custom_named_rank_udwfs() -> Result<()> {
    use datafusion::functions_window::rank::{Rank, RankType};
    use datafusion::logical_expr::registry::FunctionRegistry;
    use datafusion::logical_expr::{WindowFrame, WindowFunctionDefinition};
    use datafusion::physical_expr::window::StandardWindowExpr;
    use datafusion::physical_plan::windows::{WindowUDFExpr, create_window_expr};
    use datafusion_proto::physical_plan::DefaultPhysicalProtoConverter;
    use datafusion_proto::physical_plan::from_proto::parse_physical_window_expr;
    use datafusion_proto::physical_plan::to_proto::serialize_physical_window_expr;

    for rank_type in [RankType::Basic, RankType::Dense, RankType::Percent] {
        let udwf = Arc::new(WindowUDF::from(Rank::new(
            "custom_rank".to_string(),
            rank_type,
        )));
        let schema = Arc::new(Schema::empty());
        let expr = create_window_expr(
            &WindowFunctionDefinition::WindowUDF(Arc::clone(&udwf)),
            "result".to_string(),
            &[],
            &[],
            &[],
            Arc::new(WindowFrame::new(None)),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let codec = RemoteExecutionCodec;
        let converter = DefaultPhysicalProtoConverter {};
        let proto = serialize_physical_window_expr(&expr, &codec, &converter)?;
        let mut task_context = registered_task_context()?;
        task_context.register_udwf(Arc::clone(&udwf))?;
        let decode_context = PhysicalPlanDecodeContext::new(&task_context, &codec);
        let decoded =
            parse_physical_window_expr(&proto, &decode_context, schema.as_ref(), &converter)?;
        let decoded = decoded
            .as_any()
            .downcast_ref::<StandardWindowExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected a standard window expression"))?;
        let decoded = decoded
            .get_standard_func_expr()
            .as_any()
            .downcast_ref::<WindowUDFExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected a window UDF expression"))?;
        assert!(
            Arc::ptr_eq(decoded.fun(), &udwf),
            "rank type: {rank_type:?}"
        );
    }
    Ok(())
}

#[test]
fn test_round_trip_standard_window_udwfs() -> Result<()> {
    let udwfs = [
        cume_dist_udwf(),
        dense_rank_udwf(),
        first_value_udwf(),
        lag_udwf(),
        last_value_udwf(),
        lead_udwf(),
        nth_value_udwf(),
        rank_udwf(),
        row_number_udwf(),
        percent_rank_udwf(),
    ];

    for udwf in udwfs {
        let name = udwf.name().to_string();
        let decoded = round_trip_udwf_arc(udwf)?;
        assert_eq!(decoded.name(), name);
    }

    let decoded = round_trip_udwf(WindowUDF::from(Ntile::new()))?;
    assert!(decoded.inner().downcast_ref::<Ntile>().is_some());

    Ok(())
}

fn round_trip_expr(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_expr(&codec, expr)?;
    let ctx = registered_task_context()?;
    try_decode_physical_expr(&ctx, &codec, &bytes, schema)
}

fn as_hof(expr: &Arc<dyn PhysicalExpr>) -> Result<&HigherOrderFunctionExpr> {
    expr.downcast_ref::<HigherOrderFunctionExpr>()
        .ok_or_else(|| plan_datafusion_err!("expression is not HigherOrderFunctionExpr"))
}

fn assert_same_result(
    original: &Arc<dyn PhysicalExpr>,
    decoded: &Arc<dyn PhysicalExpr>,
    schema: SchemaRef,
    columns: Vec<ArrayRef>,
) -> Result<()> {
    let batch = RecordBatch::try_new(schema, columns)?;
    let rows = batch.num_rows();
    let original = original.evaluate(&batch)?.into_array(rows)?;
    let decoded = decoded.evaluate(&batch)?.into_array(rows)?;
    assert_eq!(original.to_data(), decoded.to_data());
    Ok(())
}

fn count_hofs(expr: &Arc<dyn PhysicalExpr>) -> Result<usize> {
    let count = std::cell::Cell::new(0usize);
    Arc::clone(expr).apply(|node| {
        if node.is::<HigherOrderFunctionExpr>() {
            count.set(count.get() + 1);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(count.get())
}

/// Builds a `filter(arr, v -> v > 2)` physical expression over a
/// single `List<Int32>` column "arr", plus the input schema and a sample
/// `[[1, 2, 3]]` list array for evaluation. Shared by the expr- and
/// plan-level distributed roundtrip tests.
fn build_filter() -> Result<(
    Arc<dyn PhysicalExpr>,
    datafusion::arrow::datatypes::SchemaRef,
    datafusion::arrow::array::ListArray,
)> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_filter::ArrayFilter;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );

    let schema = Schema::new(vec![Field::new("arr", list.data_type().clone(), true)]);
    let dfschema = DFSchema::from_unqualified_fields(
        vec![Field::new("arr", list.data_type().clone(), true)].into(),
        HashMap::new(),
    )?;

    let body = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ))
    .gt(lit(2i32));

    let func = Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["v"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    Ok((physical, schema_ref, list))
}

#[test]
fn native_higher_order_udf_round_trip() -> Result<()> {
    use datafusion_proto::physical_plan::{
        DefaultPhysicalProtoConverter, PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
    };
    use datafusion_proto::protobuf::physical_expr_node::ExprType;

    let (expr, schema, list) = build_filter()?;
    let converter = DefaultPhysicalProtoConverter {};
    let proto = converter.physical_expr_to_proto(&expr, &RemoteExecutionCodec)?;
    assert!(
        matches!(&proto.expr_type, Some(ExprType::HigherOrderUdf(node)) if node.fun_definition.is_some())
    );
    let task = registered_task_context()?;
    let ctx = PhysicalPlanDecodeContext::new(&task, &RemoteExecutionCodec);
    let decoded = converter.proto_to_physical_expr(&proto, &schema, &ctx)?;
    assert_same_result(&expr, &decoded, schema, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_filter_higher_order_expr() -> Result<()> {
    let (physical, schema_ref, list) = build_filter()?;
    as_hof(&physical)?;

    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_zip_with_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_zip_with::ArrayZipWith;

    let left = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        OffsetBuffer::<i32>::from_lengths(vec![2]),
        Arc::new(Int32Array::from(vec![1, 2])),
        None,
    );
    let right = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        OffsetBuffer::<i32>::from_lengths(vec![2]),
        Arc::new(Int32Array::from(vec![10, 20])),
        None,
    );
    let fields = vec![
        Field::new("left", left.data_type().clone(), true),
        Field::new("right", right.data_type().clone(), true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let left_value = Expr::LambdaVariable(LambdaVariable::new(
        "l".to_string(),
        Some(Arc::new(Field::new("l", DataType::Int32, true))),
    ));
    let right_value = Expr::LambdaVariable(LambdaVariable::new(
        "r".to_string(),
        Some(Arc::new(Field::new("r", DataType::Int32, true))),
    ));
    let right_lambda = lambda(["__zip_right"], col("right"));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(ArrayZipWith::new())),
        vec![
            col("left"),
            right_lambda,
            lambda(["l", "r"], left_value + right_value),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;

    assert_eq!(as_hof(&decoded)?.name(), "zip_with");
    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![Arc::new(left), Arc::new(right)],
    )
}

#[test]
fn test_round_trip_distributed_map_zip_with_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int32Builder, MapBuilder};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::map::map_zip_with::MapZipWith;

    let mut left_builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    left_builder.keys().append_value(1);
    left_builder.values().append_value(10);
    left_builder.append(true)?;
    let left = left_builder.finish();
    let mut right_builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    right_builder.keys().append_value(1);
    right_builder.values().append_value(20);
    right_builder.append(true)?;
    let right = right_builder.finish();
    let fields = vec![
        Field::new("left", left.data_type().clone(), true),
        Field::new("right", right.data_type().clone(), true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let right_value = Expr::LambdaVariable(LambdaVariable::new(
        "v2".to_string(),
        Some(Arc::new(Field::new("v2", DataType::Int32, true))),
    ));
    let right_lambda = lambda(["__map_zip_right"], col("right"));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(MapZipWith::new(
            false,
            Arc::from("America/Los_Angeles"),
        ))),
        vec![
            col("left"),
            right_lambda,
            lambda(["k", "v1", "v2"], right_value),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;

    assert_eq!(as_hof(&decoded)?.name(), "map_zip_with");
    let fun = as_hof(&physical)?.fun();
    let mut encoded = Vec::new();
    RemoteExecutionCodec.try_encode_higher_order_function(fun, &mut encoded)?;
    let decoded_udf =
        RemoteExecutionCodec.try_decode_higher_order_function(fun.name(), &encoded)?;
    let decoded_udf_inner = decoded_udf.inner();
    let Some(decoded_map_zip_with) =
        (decoded_udf_inner.as_ref() as &dyn Any).downcast_ref::<MapZipWith>()
    else {
        return plan_err!("decoded UDF is not map_zip_with");
    };
    assert!(!decoded_map_zip_with.ansi_mode());
    assert_eq!(
        decoded_map_zip_with.session_timezone(),
        "America/Los_Angeles"
    );
    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![Arc::new(left), Arc::new(right)],
    )
}

#[test]
fn test_round_trip_distributed_zip_with_null_unequal_multi_row_struct_result() -> Result<()> {
    use datafusion::arrow::array::{Int32Array, ListArray};
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable, ScalarFunction};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, ScalarUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_zip_with::ArrayZipWith;

    let left = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        OffsetBuffer::<i32>::from_lengths(vec![2, 1, 0]),
        Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let right = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        OffsetBuffer::<i32>::from_lengths(vec![1, 3, 0]),
        Arc::new(Int32Array::from(vec![
            Some(10),
            Some(20),
            Some(30),
            Some(40),
        ])),
        Some(NullBuffer::from(vec![true, true, true])),
    );
    let fields = vec![
        Field::new("left", left.data_type().clone(), true),
        Field::new("right", right.data_type().clone(), true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let left_value = Expr::LambdaVariable(LambdaVariable::new(
        "l".to_owned(),
        Some(Arc::new(Field::new("l", DataType::Int32, true))),
    ));
    let right_value = Expr::LambdaVariable(LambdaVariable::new(
        "r".to_owned(),
        Some(Arc::new(Field::new("r", DataType::Int32, true))),
    ));
    let body = Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::from(
            datafusion::functions::core::r#struct::StructFunc::new(),
        )),
        vec![left_value, right_value],
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(ArrayZipWith::new())),
        vec![col("left"), col("right"), lambda(["l", "r"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![Arc::new(left), Arc::new(right)],
    )
}

#[test]
fn test_round_trip_distributed_zip_with_ordinary_expression_and_large_list() -> Result<()> {
    use datafusion::arrow::array::{Int32Array, LargeListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::HigherOrderFunction;
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_zip_with::ArrayZipWith;

    let left = LargeListArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        OffsetBuffer::<i64>::from_lengths(vec![2, 1]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );
    let right = LargeListArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        OffsetBuffer::<i64>::from_lengths(vec![1, 2]),
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        None,
    );
    let fields = vec![
        Field::new("left", left.data_type().clone(), true),
        Field::new("right", right.data_type().clone(), true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(ArrayZipWith::new())),
        vec![col("left"), col("right"), lambda(["l", "r"], lit(5i32))],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![Arc::new(left), Arc::new(right)],
    )
}

#[test]
fn test_round_trip_distributed_zip_with_list_view_inputs() -> Result<()> {
    use datafusion::arrow::array::{Int32Array, ListViewArray};
    use datafusion::arrow::buffer::ScalarBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::HigherOrderFunction;
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_zip_with::ArrayZipWith;

    let left = ListViewArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        ScalarBuffer::from(vec![0i32, 2]),
        ScalarBuffer::from(vec![2i32, 1]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );
    let right = ListViewArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        ScalarBuffer::from(vec![0i32, 1]),
        ScalarBuffer::from(vec![1i32, 2]),
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        None,
    );
    let fields = vec![
        Field::new("left", left.data_type().clone(), true),
        Field::new("right", right.data_type().clone(), true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(ArrayZipWith::new())),
        vec![col("left"), col("right"), lambda(["l", "r"], lit(5i32))],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![Arc::new(left), Arc::new(right)],
    )
}

#[test]
fn test_round_trip_distributed_map_zip_with_duplicates_and_temporal_keys() -> Result<()> {
    use datafusion::arrow::array::{Int32Builder, MapBuilder, StringBuilder};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::map::map_zip_with::MapZipWith;

    let mut left_builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    left_builder.keys().append_value("2024-01-01");
    left_builder.values().append_value(1);
    left_builder.keys().append_value("2024-01-01 00:00:00");
    left_builder.values().append_value(2);
    left_builder.append(true)?;
    let left = left_builder.finish();
    let mut right_builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    right_builder.keys().append_value("2024-01-01 00:00:00");
    right_builder.values().append_value(3);
    right_builder.append(true)?;
    let right = right_builder.finish();
    let fields = vec![
        Field::new("left", left.data_type().clone(), true),
        Field::new("right", right.data_type().clone(), true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let v1 = Expr::LambdaVariable(LambdaVariable::new(
        "v1".to_owned(),
        Some(Arc::new(Field::new("v1", DataType::Int32, true))),
    ));
    let v2 = Expr::LambdaVariable(LambdaVariable::new(
        "v2".to_owned(),
        Some(Arc::new(Field::new("v2", DataType::Int32, true))),
    ));
    let body = Expr::Case(datafusion::logical_expr::expr::Case {
        expr: None,
        when_then_expr: vec![(Box::new(v1.clone().is_not_null()), Box::new(v1.clone()))],
        else_expr: Some(Box::new(v2)),
    });
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(MapZipWith::new(
            true,
            Arc::from("UTC"),
        ))),
        vec![col("left"), col("right"), lambda(["k", "v1", "v2"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![Arc::new(left), Arc::new(right)],
    )
}

#[test]
fn test_round_trip_distributed_map_filter_value_only() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int32Builder, MapBuilder};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::map::map_filter::MapFilter;

    let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    builder.keys().append_value(1);
    builder.values().append_null();
    builder.keys().append_value(2);
    builder.values().append_value(20);
    builder.append(true)?;
    let map = builder.finish();

    let fields = vec![Field::new("m", map.data_type().clone(), true)];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let value = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(MapFilter::new())),
        vec![col("m"), lambda(["k", "v"], value.is_not_null())],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;
    assert_eq!(as_hof(&decoded)?.name(), "map_filter");
    assert_same_result(&physical, &decoded, schema, vec![Arc::new(map)])
}

/// Distributed round-trip for `transform_values(m, (k, v) -> v + 1)` over
/// `{1: NULL, 2: 20}`. Proves the `TransformValues` higher-order UDF kind
/// survives remote encode/decode, including the value type it derives from
/// the lambda rather than from the input map.
#[test]
fn test_round_trip_distributed_transform_values() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int32Builder, MapBuilder};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::map::transform_values::TransformValues;

    let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    builder.keys().append_value(1);
    builder.values().append_null();
    builder.keys().append_value(2);
    builder.values().append_value(20);
    builder.append(true)?;
    let map = builder.finish();

    let fields = vec![Field::new("m", map.data_type().clone(), true)];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let value = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new())),
        vec![col("m"), lambda(["k", "v"], value + lit(1i32))],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, &schema)?;
    assert_eq!(as_hof(&decoded)?.name(), "transform_values");
    assert_same_result(&physical, &decoded, schema, vec![Arc::new(map)])
}

/// Distributed round-trip for `transform_keys(m, (k, v) -> k + 1)` over
/// `{1: 10, 2: 20}`. Proves the `TransformKeys` higher-order UDF kind
/// survives remote encode/decode, carrying the duplicate-key policy the
/// planner resolved from the session config.
#[test]
fn test_round_trip_distributed_transform_keys() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int32Builder, MapBuilder};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::map::transform_keys::TransformKeys;

    for (last_value_wins, preserve_duplicates) in [(false, false), (true, false), (false, true)] {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
        builder.keys().append_value(1);
        builder.values().append_value(10);
        builder.keys().append_value(2);
        builder.values().append_value(20);
        builder.append(true)?;
        let map = builder.finish();

        let fields = vec![Field::new("m", map.data_type().clone(), true)];
        let schema = Arc::new(Schema::new(fields.clone()));
        let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
        let key = Expr::LambdaVariable(LambdaVariable::new(
            "k".to_string(),
            Some(Arc::new(Field::new("k", DataType::Int32, false))),
        ));
        let udf = if preserve_duplicates {
            TransformKeys::new_preserving_duplicates()
        } else {
            TransformKeys::new(last_value_wins)
        };
        let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(udf)),
            vec![col("m"), lambda(["k", "v"], key + lit(1i32))],
        ));
        let physical = create_physical_expr(
            &logical,
            &dfschema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?;
        let decoded = round_trip_expr(&physical, &schema)?;
        assert_eq!(as_hof(&decoded)?.name(), "transform_keys");
        let decoded_udf = as_hof(&decoded)?.fun().inner();
        let decoded_transform_keys = (decoded_udf.as_ref() as &dyn Any)
            .downcast_ref::<TransformKeys>()
            .ok_or_else(|| plan_datafusion_err!("decoded UDF is not transform_keys"))?;
        assert_eq!(decoded_transform_keys.is_last_value_wins(), last_value_wins);
        assert_eq!(
            decoded_transform_keys.preserves_duplicates(),
            preserve_duplicates
        );
        assert_same_result(&physical, &decoded, schema, vec![Arc::new(map)])?;
    }
    Ok(())
}

#[test]
fn test_reject_conflicting_transform_keys_policies() {
    let udf = r#gen::HigherOrderUdf {
        higher_order_udf_kind: Some(r#gen::higher_order_udf::HigherOrderUdfKind::TransformKeys(
            r#gen::SparkTransformKeysUdf {
                last_value_wins: true,
                preserve_duplicates: true,
            },
        )),
    };
    assert!(
        RemoteExecutionCodec
            .try_decode_higher_order_function("transform_keys", &udf.encode_to_vec())
            .is_err()
    );
}

/// Distributed round-trip for `exists(arr, v -> v > 2)` over `[[1, 2, 3]]`.
/// Proves the `Exists` higher-order UDF kind survives remote encode/decode.
#[test]
fn test_round_trip_distributed_exists_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_exists::ArrayExists;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let body = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ))
    .gt(lit(2i32));
    let func = Arc::new(HigherOrderUDF::new_from_impl(ArrayExists::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["v"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    as_hof(&physical)?;
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

/// Distributed round-trip for `forall(arr, v -> v > 2)` over `[[1, 2, 3]]`.
/// Proves the `Forall` higher-order UDF kind survives remote encode/decode.
#[test]
fn test_round_trip_distributed_forall_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_forall::ArrayForall;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let body = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ))
    .gt(lit(2i32));
    let func = Arc::new(HigherOrderUDF::new_from_impl(ArrayForall::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["v"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    as_hof(&physical)?;
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_aggregate_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_aggregate::ArrayAggregate;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3, 1]),
        Arc::new(Int32Array::from(vec![1, 2, 3, 10])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let acc = Expr::LambdaVariable(LambdaVariable::new(
        "acc".to_string(),
        Some(Arc::new(Field::new("acc", DataType::Int32, true))),
    ));
    let value = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let finish_acc = Expr::LambdaVariable(LambdaVariable::new(
        "acc".to_string(),
        Some(Arc::new(Field::new("acc", DataType::Int32, true))),
    ));

    let func = Arc::new(HigherOrderUDF::new_from_impl(ArrayAggregate::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![
            col("arr"),
            lit(0i32),
            lambda(["acc", "v"], acc + value),
            lambda(["acc"], finish_acc),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    as_hof(&physical)?;
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_aggregate_element_first() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_aggregate::ArrayAggregate;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3, 1]),
        Arc::new(Int32Array::from(vec![1, 2, 3, 10])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let value = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let finish_acc = Expr::LambdaVariable(LambdaVariable::new(
        "acc".to_string(),
        Some(Arc::new(Field::new("acc", DataType::Int32, true))),
    ));

    let func = Arc::new(HigherOrderUDF::new_from_impl(
        ArrayAggregate::new_element_first(),
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![
            col("arr"),
            lit(0i32),
            lambda(["v"], value),
            lambda(["acc"], finish_acc),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    let decoded_hof = as_hof(&decoded)?;

    let udf_any = decoded_hof.fun().inner().as_ref() as &dyn std::any::Any;
    let aggregate = udf_any
        .downcast_ref::<ArrayAggregate>()
        .ok_or_else(|| plan_datafusion_err!("inner UDF is not a SparkArrayAggregate"))?;
    assert!(aggregate.is_element_first());

    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_filter_in_projection_plan() -> Result<()> {
    use datafusion::physical_expr::projection::ProjectionExpr;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::projection::ProjectionExec;

    // End-to-end at the PLAN level: a ProjectionExec carrying the
    // higher-order function must survive remote encode/decode and still
    // evaluate correctly. This exercises the path
    // datafusion-proto uses to serialize a real plan node (not just the
    // bare expression).
    let (physical, schema_ref, list) = build_filter()?;

    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema_ref)));
    let projection = ProjectionExec::try_new(
        vec![ProjectionExpr {
            expr: Arc::clone(&physical),
            alias: "result".to_string(),
        }],
        input,
    )?;

    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(projection))?;
    let ctx = registered_task_context()?;
    let decoded = try_decode_physical_plan(&ctx, &codec, &bytes)?;

    let decoded_proj = decoded
        .downcast_ref::<ProjectionExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a ProjectionExec"))?;
    let decoded_expr = &decoded_proj.expr()[0].expr;
    as_hof(decoded_expr)?;

    assert_same_result(&physical, decoded_expr, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_remote_checkpoint_write_plan() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};

    let input_schema = Arc::new(Schema::new(vec![Field::new(
        "logical_name",
        DataType::Int64,
        true,
    )]));
    let storage_schema = Arc::new(Schema::new(vec![Field::new("_c0", DataType::Int64, true)]));
    let ordering = LexOrdering::from([PhysicalSortExpr::new(
        Arc::new(Column::new("logical_name", 0)),
        SortOptions {
            descending: true,
            nulls_first: false,
        },
    )]);
    let required_ordering = vec![Some(ordering.clone().into())];
    let checkpoint = RemoteCheckpointWriteExec::try_new(
        Arc::new(EmptyExec::new(Arc::clone(&input_schema))),
        datafusion::execution::object_store::ObjectStoreUrl::parse("s3://checkpoint-bucket")?,
        object_store::path::Path::from("checkpoints/session/relation"),
        Arc::clone(&storage_schema),
        Some(ordering),
    )?;
    assert_eq!(checkpoint.required_input_ordering(), required_ordering);
    let checkpoint = Arc::new(checkpoint).replace_children(
        vec![Arc::new(EmptyExec::new(input_schema))],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    assert_eq!(checkpoint.required_input_ordering(), required_ordering);
    let codec = RemoteExecutionCodec;

    let bytes = try_encode_physical_plan(&codec, checkpoint)?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<RemoteCheckpointWriteExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a checkpoint writer"))?;

    assert_eq!(
        decoded.object_store_url().as_str(),
        "s3://checkpoint-bucket/"
    );
    assert_eq!(
        decoded.prefix(),
        &object_store::path::Path::from("checkpoints/session/relation")
    );
    assert_eq!(decoded.storage_schema(), &storage_schema);
    assert_eq!(decoded.input().schema().field(0).name(), "logical_name");
    assert_eq!(decoded.required_input_ordering(), required_ordering);
    assert!(decoded.properties().output_ordering().is_none());
    Ok(())
}

#[test]
fn test_round_trip_remote_checkpoint_commit_plan() -> Result<()> {
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::empty::EmptyExec;

    let metadata_schema = Arc::new(Schema::new(vec![Field::new(
        "metadata",
        DataType::Utf8,
        false,
    )]));
    let logical_schema = Arc::new(Schema::new(vec![Field::new(
        "logical_name",
        DataType::Int64,
        true,
    )]));
    let storage_schema = Arc::new(Schema::new(vec![Field::new("_c0", DataType::Int64, true)]));
    let key = Arc::new(Column::new("_c0", 0)) as Arc<dyn PhysicalExpr>;
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::clone(&key))])
        .ok_or_else(|| plan_datafusion_err!("expected non-empty checkpoint ordering"))?;
    let checkpoint = RemoteCheckpointCommitExec::new(
        Arc::new(EmptyExec::new(metadata_schema)),
        "relation".to_string(),
        datafusion::execution::object_store::ObjectStoreUrl::parse("s3://checkpoint-bucket")?,
        object_store::path::Path::from("checkpoints/session/relation"),
        Arc::clone(&logical_schema),
        Arc::clone(&storage_schema),
        Partitioning::Hash(vec![key], 4),
        Some(ordering),
    );
    let codec = RemoteExecutionCodec;

    let bytes = try_encode_physical_plan(&codec, Arc::new(checkpoint))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<RemoteCheckpointCommitExec>()
        .ok_or_else(|| plan_datafusion_err!("decoded plan is not a checkpoint commit"))?;

    assert_eq!(decoded.relation_id(), "relation");
    assert_eq!(decoded.logical_schema(), &logical_schema);
    assert_eq!(decoded.storage_schema(), &storage_schema);
    let Partitioning::Hash(expressions, 4) = decoded.checkpoint_partitioning() else {
        return plan_err!("expected checkpoint hash partitioning");
    };
    let partition_column = expressions[0]
        .downcast_ref::<Column>()
        .ok_or_else(|| plan_datafusion_err!("checkpoint hash key is not a column"))?;
    assert_eq!(partition_column.name(), "_c0");
    assert_eq!(partition_column.index(), 0);
    assert!(decoded.checkpoint_ordering().is_some());
    Ok(())
}

#[test]
fn test_round_trip_checkpoint_data_source_partitioning() -> Result<()> {
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::ExecutionPlanProperties;

    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
    let source = MemorySourceConfig::try_new(&[vec![], vec![]], Arc::clone(&schema), None)?;
    let key = Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
    let source = Arc::new(CheckpointDataSource::new(
        Arc::new(source),
        Partitioning::Hash(vec![key], 2),
    ));
    let scan = DataSourceExec::new(source);
    let remote_scan = RemoteDataSourceExec::new(&scan);
    let codec = RemoteExecutionCodec;

    let bytes = try_encode_physical_plan(&codec, Arc::new(remote_scan))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;

    assert!(decoded.is::<DataSourceExec>());
    assert!(matches!(
        decoded.output_partitioning(),
        Partitioning::Hash(_, 2)
    ));
    Ok(())
}

#[test]
fn test_hash_output_partitioning_decodes_higher_order_key() -> Result<()> {
    use crate::plan::ShufflePartitioning;
    use crate::task::definition::{TaskOutput, TaskOutputDistribution, TaskOutputLocator};

    let (physical, schema_ref, list) = build_filter()?;
    let codec = RemoteExecutionCodec;
    let key = try_encode_physical_expr(&codec, &physical)?;
    let output = TaskOutput {
        distribution: TaskOutputDistribution::Hash {
            keys: vec![Arc::from(key)],
            channels: 4,
        },
        locator: TaskOutputLocator::Pipelined {
            replicas: 1,
            bounded: false,
        },
    };

    let ctx = registered_task_context()?;
    let partitioning = output
        .shuffle_partitioning(&ctx, &schema_ref, &codec)
        .map_err(|e| plan_datafusion_err!("{e}"))?;

    let ShufflePartitioning::Hash(keys, channels) = partitioning else {
        return plan_err!("expected hash partitioning");
    };
    assert_eq!(channels, 4);
    let [decoded] = keys.as_slice() else {
        return plan_err!("expected one hash key, got {}", keys.len());
    };
    as_hof(decoded)?;
    assert_same_result(&physical, decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_range_partition_sample_round_trip() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use sail_physical_plan::range_sample::RangePartitionSampleExec;

    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
    let plan = RangePartitionSampleExec::try_new(Arc::new(EmptyExec::new(schema)), 300)?;
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(plan.clone()))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<RangePartitionSampleExec>()
        .ok_or_else(|| plan_datafusion_err!("expected range partition sample"))?;
    assert_eq!(decoded.sample_size(), 300);
    assert_eq!(decoded.schema(), plan.schema());
    Ok(())
}

#[test]
fn test_range_partition_resample_round_trip() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use sail_physical_plan::range_sample::RangePartitionResampleExec;

    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
    let input = Arc::new(RepartitionExec::try_new(
        Arc::new(EmptyExec::new(schema)),
        Partitioning::RoundRobinBatch(4),
    )?);
    let plan = RangePartitionResampleExec::try_new(input, 0.25, vec![1, 3])?;
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(plan.clone()))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<RangePartitionResampleExec>()
        .ok_or_else(|| plan_datafusion_err!("expected range partition resample"))?;
    assert_eq!(decoded.fraction(), 0.25);
    assert_eq!(decoded.partitions(), &[1, 3]);
    assert_eq!(decoded.schema(), plan.schema());
    Ok(())
}

#[test]
fn test_range_split_points_and_channel_round_trip() -> Result<()> {
    use datafusion::arrow::compute::SortOptions;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::expressions::Column;
    use sail_physical_plan::range_sample::RangePartitionSampleExec;

    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, true)]));
    let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
    let options = SortOptions {
        descending: true,
        nulls_first: false,
    };
    let sample: Arc<dyn ExecutionPlan> =
        Arc::new(RangePartitionSampleExec::try_new(Arc::clone(&input), 30)?);
    let sample_options = RangeSampleOptions {
        sort_options: vec![options],
        num_partitions: 5,
        sample_size: 100.0,
        partition_sample_size: 30,
    };
    let resample = Arc::new(RangeResampleExec::try_new(
        Arc::clone(&input),
        Arc::new(RangeResampleDecisionExec::try_new(
            Arc::clone(&sample),
            sample_options.clone(),
        )?),
    )?);
    let split_points = Arc::new(RangeSplitPointsExec::try_new(
        sample,
        resample,
        sample_options.clone(),
    )?);
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
        Arc::new(Column::new("key", 0)),
        options,
    )])
    .ok_or_else(|| plan_datafusion_err!("expected an ordering"))?;
    let plan = RangeChannelExec::try_new(input, split_points, ordering.clone())?;
    let codec = RemoteExecutionCodec;
    let bytes = try_encode_physical_plan(&codec, Arc::new(plan.clone()))?;
    let decoded = try_decode_physical_plan(&registered_task_context()?, &codec, &bytes)?;
    let decoded = decoded
        .downcast_ref::<RangeChannelExec>()
        .ok_or_else(|| plan_datafusion_err!("expected range channel"))?;
    assert_eq!(decoded.ordering(), &ordering);
    assert_eq!(decoded.schema(), plan.schema());
    let split_points = decoded
        .split_points()
        .downcast_ref::<RangeSplitPointsExec>()
        .ok_or_else(|| plan_datafusion_err!("expected range split points"))?;
    assert_eq!(split_points.options(), &sample_options);
    let resample = split_points
        .resample()
        .downcast_ref::<RangeResampleExec>()
        .ok_or_else(|| plan_datafusion_err!("expected range resample"))?;
    let decision = resample
        .decisions()
        .downcast_ref::<RangeResampleDecisionExec>()
        .ok_or_else(|| plan_datafusion_err!("expected range resample decision"))?;
    assert_eq!(decision.options(), &sample_options);
    Ok(())
}

#[test]
fn test_range_output_partitioning_round_trip() -> Result<()> {
    use datafusion::physical_expr::{RangePartitioning, SplitPoint};

    use crate::plan::ShufflePartitioning;
    use crate::proto::encode_remote_partitioning;
    use crate::task::definition::{TaskOutput, TaskOutputDistribution, TaskOutputLocator};
    use crate::task::r#gen as task_gen;

    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
    let key = Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(key)])
        .ok_or_else(|| plan_datafusion_err!("expected non-empty range ordering"))?;
    let expected = RangePartitioning::try_new(
        ordering,
        vec![
            SplitPoint::new(vec![ScalarValue::Int64(Some(10))]),
            SplitPoint::new(vec![ScalarValue::Int64(Some(20))]),
        ],
    )?;
    let codec = RemoteExecutionCodec;
    let encoded = encode_remote_partitioning(&codec, &Partitioning::Range(expected.clone()))?;
    let wire: task_gen::TaskOutputDistribution = TaskOutputDistribution::Range {
        partitioning: Arc::from(encoded),
        // Range repartitioning keeps its requested partition count, so a sample
        // with fewer split points leaves the last channels empty.
        channels: 4,
    }
    .into();
    let distribution = wire
        .try_into()
        .map_err(|error| plan_datafusion_err!("failed to decode task output: {error}"))?;
    let output = TaskOutput {
        distribution,
        locator: TaskOutputLocator::Pipelined {
            replicas: 1,
            bounded: false,
        },
    };

    let actual = output
        .shuffle_partitioning(&registered_task_context()?, &schema, &codec)
        .map_err(|error| plan_datafusion_err!("failed to decode range partitioning: {error}"))?;
    let ShufflePartitioning::Range(actual, channels) = actual else {
        return plan_err!("expected range partitioning, got {actual}");
    };

    assert_eq!(actual, expected);
    assert_eq!(channels, 4);
    Ok(())
}

/// `filter(arr, v -> v > threshold)` where the lambda captures an OUTER
/// column (`threshold`). Proves the captured `Column(threshold)` and the
/// two-column input schema survive encode/decode.
#[test]
fn test_round_trip_distributed_filter_with_capture() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_filter::ArrayFilter;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![5]),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
        None,
    );
    let threshold = Int32Array::from(vec![2]);

    let fields = vec![
        Field::new("arr", list.data_type().clone(), true),
        Field::new("threshold", DataType::Int32, true),
    ];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let v_var = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));
    let body = v_var.gt(col("threshold"));
    let func = Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["v"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(
        &physical,
        &decoded,
        schema_ref,
        vec![Arc::new(list), Arc::new(threshold)],
    )
}

/// Index-first `filter(arr, i -> i = 0)` built directly from
/// `ArrayFilter::new_index_first()`, mirroring the planner rewrite.
/// Proves the `index_first` flag survives encode/decode (otherwise the
/// decoded UDF would rebuild the non-index-first variant).
#[test]
fn test_round_trip_distributed_filter_index_first() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_filter::ArrayFilter;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let i_var = Expr::LambdaVariable(LambdaVariable::new(
        "i".to_string(),
        Some(Arc::new(Field::new("i", DataType::Int32, false))),
    ));
    // (i) -> i = 0, the rewritten index-first predicate.
    let body = i_var.eq(lit(0i32));
    let func = Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new_index_first()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["i"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    let decoded_hof = as_hof(&decoded)?;

    // Strongest check: the decoded inner UDF is still index-first.
    let udf_any = decoded_hof.fun().inner().as_ref() as &dyn std::any::Any;
    let filter = udf_any
        .downcast_ref::<ArrayFilter>()
        .ok_or_else(|| plan_datafusion_err!("inner UDF is not a SparkArrayFilter"))?;
    assert!(filter.is_index_first());

    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

/// `array_sort(arr, (l, r) -> case ... end)` round-trips through the remote
/// codec and still sorts correctly.
#[test]
fn test_round_trip_distributed_array_sort_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Case, Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_sort::ArraySort;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![5, 6, 1])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let l = Expr::LambdaVariable(LambdaVariable::new(
        "l".to_string(),
        Some(Arc::new(Field::new("l", DataType::Int32, true))),
    ));
    let r = Expr::LambdaVariable(LambdaVariable::new(
        "r".to_string(),
        Some(Arc::new(Field::new("r", DataType::Int32, true))),
    ));
    // (l, r) -> case when l < r then -1 when l > r then 1 else 0 end
    let body = Expr::Case(Case::new(
        None,
        vec![
            (Box::new(l.clone().lt(r.clone())), Box::new(lit(-1i32))),
            (Box::new(l.gt(r)), Box::new(lit(1i32))),
        ],
        Some(Box::new(lit(0i32))),
    ));
    let func = Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["l", "r"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    as_hof(&physical)?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_spark_sequence_lazy_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::HigherOrderFunction;
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::sequence::{Sequence, SequenceLazy};

    let fields = vec![
        Field::new("start", DataType::Int32, true),
        Field::new("stop", DataType::Int32, true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let lazy = SequenceLazy::new(Sequence::new(Arc::from("America/Los_Angeles"), true));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(lazy)),
        vec![
            lambda(["unused"], col("start")),
            lambda(["unused"], col("stop")),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, schema.as_ref())?;

    let hof = as_hof(&decoded)?;
    let udf_any = hof.fun().inner().as_ref() as &dyn std::any::Any;
    let sequence = udf_any
        .downcast_ref::<SequenceLazy>()
        .ok_or_else(|| plan_datafusion_err!("decoded HOF should be SparkSequenceLazy"))?;
    assert_eq!(sequence.session_timezone(), "America/Los_Angeles");
    assert!(sequence.ansi_mode());

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![
            Arc::new(Int32Array::from(vec![Some(1), None])),
            Arc::new(Int32Array::from(vec![Some(3), Some(3)])),
        ],
    )
}

#[test]
fn test_round_trip_distributed_convert_tz_lazy_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{StringArray, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::HigherOrderFunction;
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};

    let fields = vec![
        Field::new("source_tz", DataType::Utf8, true),
        Field::new("target_tz", DataType::Utf8, true),
        Field::new(
            "source_ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let lazy = ConvertTzLazy::new(ConvertTz::new(true).with_null_short_circuit());
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(lazy)),
        vec![
            lambda(["unused"], col("source_tz")),
            lambda(["unused"], col("target_tz")),
            lambda(["unused"], col("source_ts")),
        ],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, schema.as_ref())?;

    let hof = as_hof(&decoded)?;
    let udf_any = hof.fun().inner().as_ref() as &dyn std::any::Any;
    let convert_tz = udf_any
        .downcast_ref::<ConvertTzLazy>()
        .ok_or_else(|| plan_datafusion_err!("decoded HOF should be ConvertTzLazy"))?;
    assert!(convert_tz.classic());
    assert!(convert_tz.null_short_circuit());

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("UTC"), None])),
            Arc::new(StringArray::from(vec![Some("UTC"), Some("Not/AZone")])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(0), Some(0)])),
        ],
    )
}

#[test]
fn test_round_trip_distributed_coalesce_lazy_higher_order_expr() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::conditional::coalesce_lazy::CoalesceLazy;

    let fields = vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ];
    let schema = Arc::new(Schema::new(fields.clone()));
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
    let logical = CoalesceLazy::call(vec![
        datafusion::logical_expr::col("a"),
        datafusion::logical_expr::col("b"),
    ])?;
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;
    let decoded = round_trip_expr(&physical, schema.as_ref())?;

    let hof = as_hof(&decoded)?;
    let udf_any = hof.fun().inner().as_ref() as &dyn std::any::Any;
    if !udf_any.is::<CoalesceLazy>() {
        return Err(plan_datafusion_err!("decoded HOF should be CoalesceLazy"));
    }

    assert_same_result(
        &physical,
        &decoded,
        schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, None])),
            Arc::new(Int64Array::from(vec![Some(2), Some(3), None])),
        ],
    )
}

/// A right-only comparator routed to `ArraySort::new_swapped()`. Proves
/// the `swapped` flag survives encode/decode.
#[test]
fn test_round_trip_distributed_array_sort_swapped() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_sort::ArraySort;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![3, 1, 2])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    // The single-parameter lambda `r -> r` fed via the swapped instance.
    let r = Expr::LambdaVariable(LambdaVariable::new(
        "r".to_string(),
        Some(Arc::new(Field::new("r", DataType::Int32, true))),
    ));
    let func = Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new_swapped()));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![col("arr"), lambda(["r"], r)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    let decoded_hof = as_hof(&decoded)?;

    // Strongest check: the decoded inner UDF is still swapped.
    let udf_any = decoded_hof.fun().inner().as_ref() as &dyn std::any::Any;
    let sort = udf_any
        .downcast_ref::<ArraySort>()
        .ok_or_else(|| plan_datafusion_err!("inner UDF is not a SparkArraySort"))?;
    assert!(sort.is_swapped());

    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

#[test]
fn test_round_trip_distributed_filter_binary_index_lambda() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_filter::ArrayFilter;

    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![3]),
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let x = Expr::LambdaVariable(LambdaVariable::new(
        "x".to_string(),
        Some(Arc::new(Field::new("x", DataType::Int32, true))),
    ));
    let i = Expr::LambdaVariable(LambdaVariable::new(
        "i".to_string(),
        Some(Arc::new(Field::new("i", DataType::Int32, false))),
    ));
    let body = x.gt(lit(0i32)).and(i.gt(lit(0i32)));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new())),
        vec![col("arr"), lambda(["x", "i"], body)],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    as_hof(&decoded)?;

    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

/// Two nested `filter` HOFs: the inner filter sits in the OUTER filter's
/// ARRAY-ARGUMENT position, i.e. `filter(filter(arr, x -> x > 1), v -> v >
/// 2)` over a `List<Int32>` column. Because the inner filter is a non-lambda
/// argument of the outer filter, this exercises recursive higher-order
/// expression encode/decode with the base schema. The extended-schema
/// lambda-body branch is covered by
/// `test_round_trip_distributed_filter_nested_in_lambda_body`.
#[test]
fn test_round_trip_distributed_filter_nested() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_filter::ArrayFilter;

    // arr = [[1, 2, 3, 4, 5]] : one row, a single int array.
    let list_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let list = ListArray::new(
        list_field,
        OffsetBuffer::<i32>::from_lengths(vec![5]),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
        None,
    );

    let fields = vec![Field::new("arr", list.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let x_var = Expr::LambdaVariable(LambdaVariable::new(
        "x".to_string(),
        Some(Arc::new(Field::new("x", DataType::Int32, true))),
    ));
    let v_var = Expr::LambdaVariable(LambdaVariable::new(
        "v".to_string(),
        Some(Arc::new(Field::new("v", DataType::Int32, true))),
    ));

    // Inner filter sits in the OUTER filter's array-argument position.
    let inner_filter = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new())),
        vec![col("arr"), lambda(["x"], x_var.gt(lit(1i32)))],
    ));
    let logical = Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new())),
        vec![inner_filter, lambda(["v"], v_var.gt(lit(2i32)))],
    ));
    let physical = create_physical_expr(
        &logical,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    assert!(
        count_hofs(&decoded)? >= 2,
        "expected at least 2 HigherOrderFunctionExpr nodes"
    );
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(list)])
}

/// A `filter` HOF nested INSIDE the outer lambda's BODY:
/// `filter(arr2d, a -> filter(a, y -> y > 1) IS NOT NULL)` over a single
/// `List<List<Int32>>` column. Because the inner filter appears in the
/// outer lambda's body (not in an array-argument position), this exercises
/// lambda-body decode with the base schema extended by the outer lambda
/// parameter field.
///
/// The outer lambda body uses only natively-serialized exprs (`IS NOT NULL`
/// over the inner filter's list result) so no unregistered scalar UDF is
/// needed.
#[test]
fn test_round_trip_distributed_filter_nested_in_lambda_body() -> Result<()> {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::execution_props::ExecutionProps;
    use datafusion::logical_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion::logical_expr::{Expr, HigherOrderUDF, col, lambda, lit};
    use datafusion::physical_expr::create_physical_expr;
    use sail_function::scalar::array::array_filter::ArrayFilter;

    // arr2d = [ [[1, 2], [3]] ] : one outer row holding two inner int
    // arrays, [1, 2] and [3].
    let inner_int_field = Arc::new(Field::new_list_field(DataType::Int32, true));
    let inner_lists = ListArray::new(
        Arc::clone(&inner_int_field),
        OffsetBuffer::<i32>::from_lengths(vec![2, 1]),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    );
    let inner_list_dt = inner_lists.data_type().clone();
    let outer_field = Arc::new(Field::new_list_field(inner_list_dt.clone(), true));
    let arr2d = ListArray::new(
        outer_field,
        OffsetBuffer::<i32>::from_lengths(vec![2]),
        Arc::new(inner_lists),
        None,
    );

    let fields = vec![Field::new("arr2d", arr2d.data_type().clone(), true)];
    let schema = Schema::new(fields.clone());
    let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;

    let filter_udf = || Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new()));

    // Outer lambda element param `a` is one inner array: List<Int32>.
    let a_var = Expr::LambdaVariable(LambdaVariable::new(
        "a".to_string(),
        Some(Arc::new(Field::new("a", inner_list_dt, true))),
    ));
    // Inner lambda variable `y` ranges over the Int32 elements of `a`.
    let y_var = Expr::LambdaVariable(LambdaVariable::new(
        "y".to_string(),
        Some(Arc::new(Field::new("y", DataType::Int32, true))),
    ));
    // Inner HOF lives inside the outer lambda body.
    let inner = Expr::HigherOrderFunction(HigherOrderFunction::new(
        filter_udf(),
        vec![a_var, lambda(["y"], y_var.gt(lit(1i32)))],
    ));
    let outer = Expr::HigherOrderFunction(HigherOrderFunction::new(
        filter_udf(),
        vec![col("arr2d"), lambda(["a"], inner.is_not_null())],
    ));
    let physical = create_physical_expr(
        &outer,
        &dfschema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )?;

    let schema_ref: SchemaRef = Arc::new(schema);
    let decoded = round_trip_expr(&physical, &schema_ref)?;
    assert!(
        count_hofs(&decoded)? >= 2,
        "expected at least 2 HigherOrderFunctionExpr nodes"
    );
    assert_same_result(&physical, &decoded, schema_ref, vec![Arc::new(arr2d)])
}

#[test]
fn test_round_trip_spark_timestamp_preserves_options() -> Result<()> {
    let udf = Timestamp::try_new(Some(Arc::from("America/Los_Angeles")), true, true)?;
    let decoded = round_trip_udf(ScalarUDF::from(udf))?;

    let decoded = downcast_udf::<Timestamp>(&decoded, "SparkTimestamp")?;
    assert_eq!(decoded.timezone(), Some("America/Los_Angeles"));
    assert!(decoded.is_try());

    Ok(())
}

#[test]
fn test_round_trip_spark_to_string_preserves_timezone() -> Result<()> {
    let timezone = Some(Arc::from("Asia/Shanghai"));
    let decoded = round_trip_udf(ScalarUDF::from(
        ToUtf8View::new().with_timezone(timezone.clone()),
    ))?;
    let decoded = downcast_udf::<ToUtf8View>(&decoded, "SparkToUtf8View")?;
    assert_eq!(decoded.timezone(), timezone.as_ref());

    let decoded = round_trip_udf(ScalarUDF::from(ToUtf8::new()))?;
    let decoded = downcast_udf::<ToUtf8>(&decoded, "SparkToUtf8")?;
    assert_eq!(decoded.timezone(), None);

    Ok(())
}

#[test]
fn test_round_trip_json_udfs_preserve_timezone() -> Result<()> {
    let timezone = "Asia/Shanghai";
    let decoded = round_trip_udf(ScalarUDF::from(VariantToJsonUdf::new(timezone.into())))?;
    let decoded = downcast_udf::<VariantToJsonUdf>(&decoded, "VariantToJsonUdf")?;
    assert_eq!(decoded.timezone(), timezone);

    let decoded = round_trip_udf(ScalarUDF::from(ToJson::new(timezone.into())))?;
    let decoded = downcast_udf::<ToJson>(&decoded, "ToJson")?;
    assert_eq!(decoded.session_timezone(), timezone);

    Ok(())
}

#[test]
fn test_round_trip_qualified_interval_parsing() -> Result<()> {
    use datafusion::arrow::array::StringArray;
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::col;
    use datafusion::physical_expr::create_physical_expr;
    use datafusion::physical_expr::execution_props::ExecutionProps;
    use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata, YearMonthIntervalField};

    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
    let dfschema = DFSchema::try_from(schema.as_ref().clone())?;
    for safe in [false, true] {
        for (udf, valid) in [
            (
                ScalarUDF::from(DayTimeInterval::new(
                    Some(SparkIntervalMetadata::DayTime {
                        start_field: DayTimeIntervalField::Hour,
                        end_field: DayTimeIntervalField::Hour,
                    }),
                    safe,
                )),
                "1",
            ),
            (
                ScalarUDF::from(YearMonthInterval::new(
                    Some(SparkIntervalMetadata::YearMonth {
                        start_field: YearMonthIntervalField::Year,
                        end_field: YearMonthIntervalField::Year,
                    }),
                    safe,
                )),
                "1",
            ),
            (
                ScalarUDF::from(DayTimeInterval::new(None, safe)),
                "INTERVAL '1' HOUR",
            ),
            (
                ScalarUDF::from(YearMonthInterval::new(None, safe)),
                "INTERVAL '1' YEAR",
            ),
            (
                ScalarUDF::from(CalendarInterval::new(None, safe)),
                "1 month 2 days",
            ),
        ] {
            let decoded_udf = round_trip_udf(udf.clone())?;
            assert_eq!(&udf, decoded_udf.as_ref());
            let expression = udf.call(vec![col("value")]);
            let physical = create_physical_expr(
                &expression,
                &dfschema,
                &ExecutionProps::new(),
                &PhysicalPlanningContext::default(),
            )?;
            let decoded = round_trip_expr(&physical, &schema)?;
            let values = if safe {
                vec![Some(valid), Some("invalid"), None]
            } else {
                vec![Some(valid), Some(valid), None]
            };
            assert_same_result(
                &physical,
                &decoded,
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(values))],
            )?;
        }
    }
    Ok(())
}

#[test]
fn test_round_trip_day_time_interval_to_calendar_interval_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(DayTimeIntervalToCalendarInterval::new()))?;

    assert!(
        decoded
            .inner()
            .downcast_ref::<DayTimeIntervalToCalendarInterval>()
            .is_some()
    );
    Ok(())
}

#[test]
fn test_round_trip_float_to_decimal_preserves_options() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(FloatToDecimal::new(38, -2, true)))?;

    let decoded = downcast_udf::<FloatToDecimal>(&decoded, "FloatToDecimal")?;
    assert_eq!(decoded.precision(), 38);
    assert_eq!(decoded.scale(), -2);
    assert!(decoded.null_on_overflow());

    Ok(())
}

#[test]
fn test_round_trip_spark_date_preserves_options() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(Date::new(true)))?;

    let decoded = downcast_udf::<Date>(&decoded, "SparkDate")?;
    assert!(decoded.is_try());

    Ok(())
}

#[test]
fn test_round_trip_convert_tz_preserves_null_short_circuit() -> Result<()> {
    let udf = ConvertTz::new(true).with_null_short_circuit();
    let decoded = round_trip_udf(ScalarUDF::from(udf))?;

    let decoded = downcast_udf::<ConvertTz>(&decoded, "ConvertTz")?;
    assert!(decoded.classic());
    assert!(decoded.null_short_circuit());

    Ok(())
}

#[test]
fn test_round_trip_convert_tz_preserves_cast_mode() -> Result<()> {
    let udf = ConvertTz::cast(true).with_output_timezone(Some("America/Los_Angeles".into()));
    let decoded = round_trip_udf(ScalarUDF::from(udf))?;

    let decoded = downcast_udf::<ConvertTz>(&decoded, "ConvertTz")?;
    assert_eq!(decoded.mode(), ConvertTzMode::TryCast);
    assert_eq!(
        decoded.output_timezone().map(|timezone| timezone.as_ref()),
        Some("America/Los_Angeles")
    );

    Ok(())
}

#[test]
fn test_round_trip_spark_unix_timestamp_preserves_options() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(UnixTimestamp::new(
        Arc::from("America/Los_Angeles"),
        true,
    )))?;

    let decoded = downcast_udf::<UnixTimestamp>(&decoded, "SparkUnixTimestamp")?;
    assert_eq!(decoded.session_timezone(), "America/Los_Angeles");
    assert!(decoded.ansi_mode());

    Ok(())
}

#[test]
fn test_round_trip_spark_sequence_preserves_options() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(Sequence::new(
        Arc::from("America/Los_Angeles"),
        false,
    )))?;

    let decoded = downcast_udf::<Sequence>(&decoded, "SparkSequence")?;
    assert_eq!(decoded.session_timezone(), "America/Los_Angeles");
    assert!(!decoded.ansi_mode());

    Ok(())
}

#[test]
fn test_round_trip_spark_sequence_preserves_true_ansi_mode() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(Sequence::new(
        Arc::from("America/Los_Angeles"),
        true,
    )))?;

    let decoded = downcast_udf::<Sequence>(&decoded, "SparkSequence")?;
    assert_eq!(decoded.session_timezone(), "America/Los_Angeles");
    assert!(decoded.ansi_mode());

    Ok(())
}

#[test]
fn test_round_trip_spark_date_format_round_trip() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(DateFormat::new(Arc::from("UTC"))))?;

    assert!(decoded.inner().downcast_ref::<DateFormat>().is_some());
    Ok(())
}

#[test]
fn test_round_trip_spark_sqrt_standard_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(Sqrt::new()))?;

    assert!(decoded.inner().downcast_ref::<Sqrt>().is_some());
    Ok(())
}

#[test]
fn test_round_trip_with_metadata_standard_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(WithMetadataFunc::new()))?;

    downcast_udf::<WithMetadataFunc>(&decoded, "WithMetadataFunc")?;
    assert_eq!(decoded.name(), "with_metadata");
    Ok(())
}

#[test]
fn test_round_trip_spark_date_part_standard_udf() -> Result<()> {
    let decoded = round_trip_udf(ScalarUDF::from(DatePart::new()))?;

    assert!(decoded.inner().downcast_ref::<DatePart>().is_some());
    assert_eq!(decoded.name(), "date_part");

    Ok(())
}

fn registered_task_context() -> Result<TaskContext> {
    let mut config = datafusion::prelude::SessionConfig::new();
    config.update_extension(crate::proto::register_proto)?;
    Ok(TaskContext::default().with_session_config(config))
}

#[test]
fn range_named_decoder_and_legacy_payload() -> Result<()> {
    use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
    use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
    use datafusion_proto::protobuf::{PhysicalExtensionNode, PhysicalPlanNode};
    use sail_logical_plan::range::Range;
    use sail_physical_plan::range::RangeExec;

    use crate::proto::{decode_remote_physical_plan, encode_remote_physical_plan};

    // Encoded with the original sail.plan schema for range(2, 29, 3), four partitions, projection [0].
    const LEGACY_PAYLOAD: &[u8] = &[
        0x0a, 0x17, 0x08, 0x02, 0x10, 0x1d, 0x18, 0x03, 0x20, 0x04, 0x2a, 0x0a, 0x0a, 0x08, 0x0a,
        0x02, 0x69, 0x64, 0x12, 0x02, 0x52, 0x00, 0x32, 0x01, 0x00,
    ];

    let ctx = registered_task_context()?;
    let range = Range {
        start: 2,
        end: 29,
        step: 3,
    };
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let plan = RangeExec::try_new(range.clone(), 4, Arc::clone(&schema), vec![0])?;
    let bytes = encode_remote_physical_plan(&DefaultPhysicalExtensionCodec {}, Arc::new(plan))?;
    let named = try_decode_message::<PhysicalPlanNode>(&bytes)?;
    let Some(PhysicalPlanType::Extension(extension)) = named.physical_plan_type else {
        return plan_err!("expected an extension plan");
    };
    assert_eq!(extension.plan_name.as_deref(), Some("sail.RangeExec"));
    assert_eq!(extension.node, LEGACY_PAYLOAD);
    let unnamed = PhysicalPlanNode {
        physical_plan_type: Some(PhysicalPlanType::Extension(PhysicalExtensionNode {
            node: LEGACY_PAYLOAD.to_vec(),
            inputs: vec![],
            plan_name: None,
        })),
    };
    for decoded in [
        decode_remote_physical_plan(&ctx, &DefaultPhysicalExtensionCodec {}, &bytes)?,
        decode_remote_physical_plan(&ctx, &RemoteExecutionCodec, &unnamed.encode_to_vec())?,
    ] {
        let decoded = decoded
            .downcast_ref::<RangeExec>()
            .ok_or_else(|| plan_datafusion_err!("expected RangeExec"))?;
        assert_eq!(decoded.range(), &range);
        assert_eq!(decoded.num_partitions(), 4);
        assert_eq!(decoded.original_schema(), &schema);
        assert_eq!(decoded.projection(), &[0]);
    }
    Ok(())
}

#[test]
fn nested_named_plan_and_legacy_inputs() -> Result<()> {
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
    use sail_physical_plan::tail::TailExec;

    let child = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let tail = Arc::new(TailExec::new(child, 7));
    let ctx = registered_task_context()?;
    let default_codec = DefaultPhysicalExtensionCodec {};
    let bytes = try_encode_physical_plan(&default_codec, tail)?;
    let mut message = try_decode_message::<PhysicalPlanNode>(&bytes)?;
    let Some(PhysicalPlanType::Extension(ext)) = &mut message.physical_plan_type else {
        return plan_err!("expected an extension");
    };
    assert_eq!(ext.plan_name.as_deref(), Some("sail.TailExec"));
    assert!(ext.inputs.is_empty());
    let Some(NodeKind::Tail(payload)) =
        try_decode_message::<ExtendedPhysicalPlanNode>(&ext.node)?.node_kind
    else {
        return plan_err!("expected a tail payload");
    };
    // Historical messages also included each child in DataFusion's outer inputs.
    ext.plan_name = None;
    ext.inputs.push(try_decode_message(&payload.input)?);
    for decoded in [
        try_decode_physical_plan(&ctx, &default_codec, &bytes)?,
        try_decode_physical_plan(
            &TaskContext::default(),
            &RemoteExecutionCodec,
            &message.encode_to_vec(),
        )?,
    ] {
        let tail = decoded
            .downcast_ref::<TailExec>()
            .ok_or_else(|| plan_datafusion_err!("expected TailExec"))?;
        assert_eq!(tail.fetch(), 7);
        assert!(tail.input().is::<EmptyExec>());
    }
    Ok(())
}
