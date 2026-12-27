// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::collections::HashMap;
use std::convert::TryInto;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, LazyLock};

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::common::config::{ArrowOptions, CsvOptions, TableParquetOptions};
use datafusion::common::parsers::CompressionTypeVariant;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{
    Constraint, Constraints, JoinSide, Result, ScalarValue, Statistics, plan_datafusion_err,
    plan_err,
};
use datafusion::datasource::file_format::csv::CsvSink;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::json::JsonSink;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, FileSink, FileSinkConfig, FileSource, JsonSource,
    ParquetSource,
};
use datafusion::datasource::sink::DataSinkExec;
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::{SessionStateDefaults, TaskContext};
use datafusion::functions::core::greatest::GreatestFunc;
use datafusion::functions::core::input_file_name::InputFileNameFunc;
use datafusion::functions::core::least::LeastFunc;
use datafusion::functions::core::overlay::OverlayFunc;
use datafusion::functions::core::with_metadata::WithMetadataFunc;
use datafusion::functions::string::repeat::RepeatFunc;
use datafusion::functions_nested::extract::ArrayElement;
use datafusion::functions_nested::map_extract::MapExtract;
use datafusion::functions_window::cume_dist::{CumeDist, cume_dist_udwf};
use datafusion::functions_window::lead_lag::{WindowShift, lag_udwf, lead_udwf};
use datafusion::functions_window::nth_value::{
    NthValue, first_value_udwf, last_value_udwf, nth_value_udwf,
};
use datafusion::functions_window::rank::{dense_rank_udwf, percent_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::{RowNumber, row_number_udwf};
use datafusion::logical_expr::{
    AggregateUDF, AggregateUDFImpl, ScalarUDF, ScalarUDFImpl, WindowUDF,
};
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::physical_expr::equivalence::{EquivalenceClass, EquivalenceGroup};
use datafusion::physical_expr::expressions::{Column, LambdaExpr, LambdaVariable};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{
    AcrossPartitions, ConstExpr, EquivalenceProperties, LexOrdering, LexRequirement, Partitioning,
    PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx;
use datafusion::physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx;
use datafusion::physical_plan::aggregates::{AggregateExec, PhysicalGroupBy};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, PushedDownPredicate,
};
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::sorts::partial_sort::PartialSortExec;
use datafusion::physical_plan::sorts::partitioned_topk::{PartitionedTopKExec, WindowFnKind};
use datafusion::physical_plan::work_table::WorkTableExec;
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::from_proto::{
    parse_physical_sort_exprs, parse_protobuf_file_scan_config, parse_protobuf_partitioning,
};
use datafusion_proto::physical_plan::to_proto::{
    serialize_file_scan_config, serialize_partitioning, serialize_physical_sort_exprs,
};
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{JoinType as ProtoJoinType, PhysicalSortExprNode};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use datafusion_spark::function::bitmap::bitmap_count::BitmapCount;
use datafusion_spark::function::bitwise::bit_count::SparkBitCount;
use datafusion_spark::function::bitwise::bit_get::SparkBitGet;
use datafusion_spark::function::bitwise::bitwise_not::SparkBitwiseNot;
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval;
use datafusion_spark::function::hash::crc32::SparkCrc32;
use datafusion_spark::function::hash::sha1::SparkSha1;
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use datafusion_spark::function::json::json_tuple::JsonTuple;
use datafusion_spark::function::map::map_from_arrays::MapFromArrays;
use datafusion_spark::function::map::map_from_entries::MapFromEntries;
use datafusion_spark::function::math::expm1::SparkExpm1;
use datafusion_spark::function::math::hex::SparkHex;
use datafusion_spark::function::math::width_bucket::SparkWidthBucket;
use datafusion_spark::function::string::elt::SparkElt;
use datafusion_spark::function::string::format_string::FormatStringFunc;
use datafusion_spark::function::string::length::SparkLengthFunc;
use datafusion_spark::function::string::luhn_check::SparkLuhnCheck;
use datafusion_spark::function::url::try_url_decode::TryUrlDecode;
use datafusion_spark::function::url::url_decode::UrlDecode;
use datafusion_spark::function::url::url_encode::UrlEncode;
use prost::Message;
use sail_cache::scope::ScopedParquetFileReaderFactory;
use sail_catalog_system::physical_plan::SystemTableExec;
use sail_common_datafusion::array::record_batch::{read_record_batches, write_record_batches};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseExecutionContext, PartitionTransform,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{CatalogFileCommit, PhysicalSinkMode};
use sail_common_datafusion::input_file::{
    InputFileBlockLengthFunc, InputFileBlockStartFunc, InputFileMetadataSource,
};
use sail_common_datafusion::lakeprocedure::LakeProcedureRootPlacement;
use sail_common_datafusion::min_max::min_max_agg::{Max, Min};
use sail_common_datafusion::scan::with_parquet_options;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionCastMode, SchemaEvolutionDefaultExpr,
    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching, StructFieldMatching,
};
use sail_common_datafusion::session::time_zone::{query_start, session_time_zone};
use sail_common_datafusion::udf::StreamUDF;
use sail_data_source::formats::arrow::{ArrowSink, ArrowSource};
use sail_data_source::formats::avro::{AvroSink, AvroSource};
use sail_data_source::formats::binary::source::BinarySource;
use sail_data_source::formats::console::ConsoleSinkExec;
use sail_data_source::formats::csv::{CsvSource, SparkCsvSink};
use sail_data_source::formats::json::{JsonSource as SailJsonSource, SparkJsonSink};
use sail_data_source::formats::noop::NoopSinkExec;
use sail_data_source::formats::parquet::writer::exec::ParquetWriteExec;
use sail_data_source::formats::python::{
    InputPartition, PythonDataSourceExec, PythonDataSourceWriteCommitExec,
    PythonDataSourceWriteExec,
};
use sail_data_source::formats::rate::RateSourceExec;
use sail_data_source::formats::socket::{SocketReadOptions, SocketSourceExec};
use sail_data_source::formats::temporal::FileTemporalOptions;
use sail_data_source::formats::text::source::TextSource;
use sail_data_source::formats::text::writer::{TextSink, TextWriterOptions};
use sail_data_source::listing::commit::{FileWriteCommitExec, FileWriteOverwriteMode};
use sail_data_source::listing::delete::FileDeleteExec;
use sail_data_source::listing::partition_write::{HivePartitionValue, HivePartitionWriteExec};
use sail_data_source::listing::staged_commit::{StagedFileWriteCommitExec, StagedFileWriteExec};
use sail_data_source::options::r#gen::RateReadOptions;
use sail_delta_lake::physical_plan::{
    DeletionVectorRowOperationMode, DeletionVectorRowsWriterConfig, DeletionVectorRowsWriterExec,
    DeltaCommitContext, DeltaCommitExec, DeltaDecodePath, DeltaDiscoveryExec, DeltaLogReplayExec,
    DeltaLogReplayMode, DeltaMetadataStatsExec, DeltaPathKey, DeltaRemoveActionsExec,
    DeltaScanByAddsExec, DeltaSnapshotContext, DeltaStagedCreate, DeltaWriteContext,
    DeltaWriterExec,
};
use sail_delta_lake::schema::PhysicalPartitionColumn;
use sail_delta_lake::spec::{
    Action, ColumnMappingMode, ColumnMetadataKey, DeltaOperation, StructType,
};
use sail_function::aggregate::approx_percentile::ApproxPercentileCont;
use sail_function::aggregate::array_agg::ArrayAgg;
use sail_function::aggregate::average::Avg;
use sail_function::aggregate::bit_and_or_xor::{BitwiseOperation, BitwiseOperationType};
use sail_function::aggregate::bitmap_and_agg::BitmapAndAgg;
use sail_function::aggregate::bitmap_construct_agg::BitmapConstructAgg;
use sail_function::aggregate::bitmap_or_agg::BitmapOrAgg;
use sail_function::aggregate::bool_and_or::{BoolAnd, BoolOr};
use sail_function::aggregate::count_min_sketch::CountMinSketch;
use sail_function::aggregate::first_last::{FirstValue, LastValue};
use sail_function::aggregate::grouping_id::GroupingId;
use sail_function::aggregate::histogram_numeric::HistogramNumeric;
use sail_function::aggregate::hll_sketch::{HllSketchAgg, HllUnionAgg};
use sail_function::aggregate::kurtosis::Kurtosis;
use sail_function::aggregate::max_min_by::{MaxBy, MinBy};
use sail_function::aggregate::mode::Mode;
use sail_function::aggregate::percentile::Percentile;
use sail_function::aggregate::percentile_disc::PercentileDisc;
use sail_function::aggregate::product::Product;
use sail_function::aggregate::regr::{Regr, RegrType};
use sail_function::aggregate::schema_of_variant_agg::SchemaOfVariantAgg;
use sail_function::aggregate::skewness::SkewnessFunc;
use sail_function::aggregate::theta_sketch::{ThetaIntersectionAgg, ThetaSketchAgg, ThetaUnionAgg};
use sail_function::aggregate::try_avg::TryAvg;
use sail_function::aggregate::vector_avg::VectorAvg;
use sail_function::aggregate::vector_sum::VectorSum;
use sail_function::scalar::array::array_compact::ArrayCompact;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::array::array_intersect::ArrayIntersect;
use sail_function::scalar::array::array_item_with_position::ArrayItemWithPosition;
use sail_function::scalar::array::array_min_max::{ArrayMax, ArrayMin};
use sail_function::scalar::array::array_position::ArrayPosition;
use sail_function::scalar::array::arrays_zip::ArraysZip;
use sail_function::scalar::array::sequence::Sequence;
use sail_function::scalar::array::shuffle::Shuffle;
use sail_function::scalar::collection::concat::Concat;
use sail_function::scalar::collection::element::CollectionElement;
use sail_function::scalar::collection::reverse::Reverse;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::spark_cast::SparkCast;
use sail_function::scalar::correlation_cast::CorrelationCast;
use sail_function::scalar::csv::SchemaOfCsv;
use sail_function::scalar::csv::from_csv::FromCSV;
use sail_function::scalar::csv::to_csv::ToCsv;
use sail_function::scalar::datetime::convert_tz::ConvertTz;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_format::{DateFormat, FromUnixTime};
use sail_function::scalar::datetime::date_part::DatePart;
use sail_function::scalar::datetime::date_trunc::DateTrunc;
use sail_function::scalar::datetime::last_day::LastDay;
use sail_function::scalar::datetime::make_time::MakeTime;
use sail_function::scalar::datetime::make_timestamp::{MakeDate, MakeTimestamp};
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;
use sail_function::scalar::datetime::negate_duration::NegateDuration;
use sail_function::scalar::datetime::next_day::NextDay;
use sail_function::scalar::datetime::time::{Time, TimeAddInterval};
use sail_function::scalar::datetime::time_diff::TimeDiff;
use sail_function::scalar::datetime::time_trunc::TimeTrunc;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp::numeric::EpochConvert;
use sail_function::scalar::datetime::timestamp_add_interval::{
    DateAddInterval, MonthsBetween, TimestampAddInterval, TimestampDiff,
};
use sail_function::scalar::datetime::timestamp_now::{ClockKind, SparkClock};
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;
use sail_function::scalar::datetime::window_buckets::WindowBuckets;
use sail_function::scalar::explode::{Explode, MapExplodeEntry, explode_name_to_kind};
use sail_function::scalar::geo::st_asbinary::StAsBinary;
use sail_function::scalar::geo::st_geogfromwkb::StGeogFromWKB;
use sail_function::scalar::geo::st_geomfromwkb::StGeomFromWKB;
use sail_function::scalar::hash::murmur3_hash::Murmur3Hash;
use sail_function::scalar::json::{
    FromJson, JsonAsText, JsonLength, JsonObjectKeys, SchemaOfJson, ToJson,
};
use sail_function::scalar::map::canonicalize_map::CanonicalizeMap;
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from;
use sail_function::scalar::map::str_to_map::StrToMap;
use sail_function::scalar::math::abs::Abs;
use sail_function::scalar::math::bin::Bin;
use sail_function::scalar::math::bround::BRound;
use sail_function::scalar::math::ceil_floor::{Ceil, Floor};
use sail_function::scalar::math::conv::Conv;
use sail_function::scalar::math::div::Div;
use sail_function::scalar::math::negative::Negative;
use sail_function::scalar::math::pmod::Pmod;
use sail_function::scalar::math::rand_poisson::RandPoisson;
use sail_function::scalar::math::randn::Randn;
use sail_function::scalar::math::random::Random;
use sail_function::scalar::math::signum::Signum;
use sail_function::scalar::math::sqrt::Sqrt;
use sail_function::scalar::math::try_add::TryAdd;
use sail_function::scalar::math::try_div::TryDiv;
use sail_function::scalar::math::try_mod::TryMod;
use sail_function::scalar::math::try_mult::TryMult;
use sail_function::scalar::math::try_subtract::TrySubtract;
use sail_function::scalar::math::unhex::UnHex;
use sail_function::scalar::math::uniform::Uniform;
use sail_function::scalar::math::utils::partition_random::PartitionSeed;
use sail_function::scalar::misc::aes::{AESDecrypt, AESEncrypt, TryAESDecrypt, TryAESEncrypt};
use sail_function::scalar::misc::hll_sketch::{HllSketchEstimate, HllUnion};
use sail_function::scalar::misc::hmac::Hmac;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
use sail_function::scalar::misc::theta_sketch::{
    ThetaDifference, ThetaIntersection, ThetaSketchEstimate, ThetaUnion,
};
use sail_function::scalar::misc::uuid::Uuid;
use sail_function::scalar::misc::version::Version;
use sail_function::scalar::mixed_numeric::MixedNumeric;
use sail_function::scalar::multi_expr::MultiExpr;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_function::scalar::predicate::rewrite_like_pattern::RewriteLikePatternFunc;
use sail_function::scalar::predicate::rlike::RLike;
use sail_function::scalar::spark_order_key::SparkOrderKey;
use sail_function::scalar::string::base32::{FromBase32, ToBase32};
use sail_function::scalar::string::base64::{Base64, Unbase64};
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_function::scalar::string::concat_ws::ConcatWs;
use sail_function::scalar::string::encode_decode::{Decode, Encode};
use sail_function::scalar::string::format_number::FormatNumber;
use sail_function::scalar::string::jaro_winkler::JaroWinklerSimilarity;
use sail_function::scalar::string::length::{BitLength, OctetLength};
use sail_function::scalar::string::levenshtein::Levenshtein;
use sail_function::scalar::string::lower::LowerFunc;
use sail_function::scalar::string::ltrim::LtrimFunc;
use sail_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use sail_function::scalar::string::mask::Mask;
use sail_function::scalar::string::quote::Quote;
use sail_function::scalar::string::randstr::Randstr;
use sail_function::scalar::string::regexp_extract_all::{RegexpExtract, RegexpExtractAll};
use sail_function::scalar::string::replace::ReplaceFunc;
use sail_function::scalar::string::rtrim::RtrimFunc;
use sail_function::scalar::string::sentences::Sentences;
use sail_function::scalar::string::soundex::Soundex;
use sail_function::scalar::string::split::Split;
use sail_function::scalar::string::to_binary::{ToBinary, TryToBinary};
use sail_function::scalar::string::to_char::ToChar;
use sail_function::scalar::string::to_number::ToNumber;
use sail_function::scalar::string::upper::UpperFunc;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;
use sail_function::scalar::r#struct::drop_struct_field::DropStructField;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::r#struct::update_struct_field::UpdateStructField;
use sail_function::scalar::url::parse_url::ParseUrl;
use sail_function::scalar::url::try_parse_url::TryParseUrl;
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::is_variant_null::IsVariantNullUdf;
use sail_function::scalar::variant::parse_json::ParseJson;
use sail_function::scalar::variant::schema_of_variant::SchemaOfVariantUdf;
use sail_function::scalar::variant::to_variant_object::ToVariantObjectUdf;
use sail_function::scalar::variant::variant_explode::VariantExplodeUdf;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_function::scalar::variant::variant_to_json::VariantToJsonUdf;
use sail_function::scalar::vector::cosine_similarity::VectorCosineSimilarity;
use sail_function::scalar::vector::inner_product::VectorInnerProduct;
use sail_function::scalar::vector::l2_distance::VectorL2Distance;
use sail_function::scalar::vector::norm::VectorNorm;
use sail_function::scalar::vector::normalize::VectorNormalize;
use sail_function::scalar::xml::from_xml::FromXml;
use sail_function::scalar::xml::schema_of_xml::SchemaOfXml;
use sail_function::scalar::xml::to_xml::ToXml;
use sail_function::scalar::xml::xpath::Xpath;
use sail_function::scalar::xml::xpath_typed::{XpathTyped, xpath_typed_name_to_kind};
use sail_function::window::{
    FirstLastValue, FirstLastValueKind, Ntile, RangeBoundMode, SparkTemporalRangeUdwf,
    TemporalRangeConfig, TemporalRangeInner,
};
use sail_iceberg::datasource::iceberg_schema_evolution_adapter;
use sail_iceberg::datasource::imported_source::IcebergImportedFileSource;
use sail_iceberg::physical_plan::merge_metadata_exec::UnsupportedIcebergRowScanExec;
use sail_iceberg::physical_plan::{
    IcebergCommitExec, IcebergDeleteApplyExec, IcebergDiscoveryExec,
    IcebergEqualityDeleteWriterExec, IcebergFileTasksExec, IcebergManifestScanExec,
    IcebergMergeMetadataExec, IcebergMetadataRelationExec, IcebergMetadataScanExec,
    IcebergPartitionTransformExpr, IcebergProcedureExec, IcebergRewriteExec,
    IcebergScanByDataFilesExec, IcebergStatisticsExec, IcebergTableStatsExec, IcebergWriterExec,
    IcebergZOrderExpr,
};
use sail_iceberg::spec::Transform as IcebergTransform;
use sail_iceberg::{IcebergWriteContext, IcebergWriterExecOptions, SnapshotUpdateKind};
use sail_logical_plan::range::Range;
use sail_logical_plan::show_string::{ShowStringFormat, ShowStringStyle};
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::data_source::RemoteDataSourceExec;
use sail_physical_plan::lake_procedure::LakeProcedureExec;
use sail_physical_plan::map_partitions::MapPartitionsExec;
use sail_physical_plan::merge_cardinality_check::MergeCardinalityCheckExec;
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::range::RangeExec;
use sail_physical_plan::range_sample::{RangePartitionResampleExec, RangePartitionSampleExec};
use sail_physical_plan::range_split::{
    RangeChannelExec, RangeResampleDecisionExec, RangeResampleExec, RangeSampleOptions,
    RangeSplitPointsExec,
};
use sail_physical_plan::remote_checkpoint::{
    CheckpointDataSource, RemoteCheckpointCommitExec, RemoteCheckpointWriteExec,
};
use sail_physical_plan::schema_pivot::SchemaPivotExec;
use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};
use sail_physical_plan::show_string::ShowStringExec;
use sail_physical_plan::spark_partition_id::SparkPartitionIdExec;
use sail_physical_plan::streaming::collector::StreamCollectorExec;
use sail_physical_plan::streaming::filter::StreamFilterExec;
use sail_physical_plan::streaming::limit::StreamLimitExec;
use sail_physical_plan::streaming::source_adapter::StreamSourceAdapterExec;
use sail_physical_plan::tail::TailExec;
use sail_python_udf::config::PySparkUdfConfig;
use sail_python_udf::udf::pyspark_batch_collector::PySparkBatchCollectorUDF;
use sail_python_udf::udf::pyspark_cogroup_map_udf::PySparkCoGroupMapUDF;
use sail_python_udf::udf::pyspark_group_map_udf::{PySparkGroupMapMode, PySparkGroupMapUDF};
use sail_python_udf::udf::pyspark_map_iter_udf::{PySparkMapIterKind, PySparkMapIterUDF};
use sail_python_udf::udf::pyspark_scalar_iter_udf::PySparkScalarPandasIterUDF;
use sail_python_udf::udf::pyspark_udaf::{
    PySparkAggregateMode, PySparkGroupAggKind, PySparkGroupAggregateUDF,
};
use sail_python_udf::udf::pyspark_udf::{PySparkUDF, PySparkUdfKind};
use sail_python_udf::udf::pyspark_udtf::{PySparkUDTF, PySparkUdtfKind};
use sail_system_store::catalog::SystemTable;
use serde::Serialize;
use serde::de::DeserializeOwned;
use url::Url;

use crate::plan::r#gen::extended_aggregate_udf::UdafKind;
use crate::plan::r#gen::extended_physical_expr_node::ExprKind;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::plan::r#gen::extended_scalar_udf::UdfKind;
use crate::plan::r#gen::extended_stream_udf::StreamUdfKind;
use crate::plan::r#gen::extended_window_udf::UdwfKind;
use crate::plan::r#gen::{
    CastColumnExprNode, ExtendedAggregateUdf, ExtendedPhysicalExprNode, ExtendedPhysicalPlanNode,
    ExtendedScalarUdf, ExtendedStreamUdf, ExtendedWindowUdf, HilbertColumnPath, HilbertKeyExprNode,
    IcebergPartitionTransformExprNode, LambdaExprNode, LambdaVariableExprNode, ZOrderColumnPath,
    ZOrderKeyExprNode,
};
use crate::plan::{StageInputExec, r#gen};
use crate::proto::converter::MAX_EMPTY_GROUPING_SETS;
use crate::proto::decode::{
    try_decode_field_ref, try_decode_message, try_decode_physical_expr_with_converter,
    try_decode_physical_plan_with_converter, try_decode_schema,
};
#[cfg(test)]
use crate::proto::decode::{try_decode_physical_expr, try_decode_physical_plan};
use crate::proto::encode::{
    physical_expr_to_proto_with_converter, try_encode_field_ref, try_encode_message,
    try_encode_physical_expr_with_converter, try_encode_physical_plan_with_converter,
    try_encode_schema,
};
#[cfg(test)]
use crate::proto::encode::{try_encode_physical_expr, try_encode_physical_plan};

pub struct RemoteExecutionCodec;

impl RemoteExecutionCodec {
    pub fn with_task_context(task_ctx: Arc<TaskContext>) -> TaskContextExecutionCodec {
        TaskContextExecutionCodec { task_ctx }
    }

    fn encode_range_bound_mode(mode: RangeBoundMode) -> i32 {
        match mode {
            RangeBoundMode::Unbounded => r#gen::RangeBoundMode::Unbounded as i32,
            RangeBoundMode::CurrentRow => r#gen::RangeBoundMode::CurrentRow as i32,
            RangeBoundMode::Expr => r#gen::RangeBoundMode::Expr as i32,
        }
    }

    fn try_decode_range_bound_mode(raw: i32) -> Result<RangeBoundMode> {
        match r#gen::RangeBoundMode::try_from(raw)
            .map_err(|_| plan_datafusion_err!("invalid RangeBoundMode value: {raw}"))?
        {
            r#gen::RangeBoundMode::Unbounded => Ok(RangeBoundMode::Unbounded),
            r#gen::RangeBoundMode::CurrentRow => Ok(RangeBoundMode::CurrentRow),
            r#gen::RangeBoundMode::Expr => Ok(RangeBoundMode::Expr),
        }
    }
}

pub struct TaskContextExecutionCodec {
    task_ctx: Arc<TaskContext>,
}

impl Debug for TaskContextExecutionCodec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "TaskContextExecutionCodec")
    }
}

impl PhysicalExtensionCodec for TaskContextExecutionCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        RemoteExecutionCodec.try_decode(buf, inputs, ctx, proto_converter)
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        RemoteExecutionCodec.try_encode(node, buf, proto_converter)
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        if buf.is_empty()
            && let Some(udf) = self.task_ctx.scalar_functions().get(name).cloned()
        {
            return Ok(udf);
        }
        RemoteExecutionCodec.try_decode_udf(name, buf)
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        RemoteExecutionCodec.try_encode_udf(node, buf)
    }

    fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
        if buf.is_empty()
            && let Some(udaf) = self.task_ctx.aggregate_functions().get(name).cloned()
        {
            return Ok(udaf);
        }
        RemoteExecutionCodec.try_decode_udaf(name, buf)
    }

    fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> Result<()> {
        RemoteExecutionCodec.try_encode_udaf(node, buf)
    }

    fn try_decode_udwf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
        if buf.is_empty()
            && let Some(udwf) = self.task_ctx.window_functions().get(name).cloned()
        {
            return Ok(udwf);
        }
        RemoteExecutionCodec.decode_udwf_with_codec(self, name, buf)
    }

    fn try_encode_udwf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
        RemoteExecutionCodec.try_encode_udwf(node, buf)
    }

    fn try_decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
        ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        RemoteExecutionCodec.try_decode_expr(buf, inputs, ctx)
    }

    fn try_encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
        ctx: &PhysicalExprEncodeCtx<'_>,
    ) -> Result<()> {
        RemoteExecutionCodec.try_encode_expr(node, buf, ctx)
    }
}

impl Debug for RemoteExecutionCodec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "RemoteExecutionCodec")
    }
}

impl PhysicalExtensionCodec for RemoteExecutionCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let node = ExtendedPhysicalPlanNode::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode plan: {e}"))?;
        let ExtendedPhysicalPlanNode { node_kind } = node;
        let node_kind = match node_kind {
            Some(x) => x,
            None => return plan_err!("no physical plan node found"),
        };
        match node_kind {
            NodeKind::EmptyGroupingSets(r#gen::EmptyGroupingSetsExecNode { group_count }) => {
                if group_count > MAX_EMPTY_GROUPING_SETS as u64 {
                    return plan_err!(
                        "empty grouping set count {group_count} exceeds supported maximum {MAX_EMPTY_GROUPING_SETS}"
                    );
                }
                let count = usize::try_from(group_count)
                    .map_err(|_| plan_datafusion_err!("group count does not fit in usize"))?;
                let [plan] = inputs else {
                    return plan_err!("expected one aggregate for empty grouping sets");
                };
                let aggregate = plan.downcast_ref::<AggregateExec>().ok_or_else(|| {
                    plan_datafusion_err!("expected an empty grouping sets aggregate")
                })?;
                let groups = aggregate.group_expr();
                if !groups.is_empty()
                    || !groups.has_grouping_set()
                    || !groups.null_expr().is_empty()
                {
                    return plan_err!("expected zero-column grouping sets");
                }
                let mut masks = Vec::new();
                masks.try_reserve_exact(count).map_err(|error| {
                    plan_datafusion_err!("cannot allocate empty grouping sets: {error}")
                })?;
                masks.resize_with(count, Vec::new);
                let restored = AggregateExec::try_new(
                    *aggregate.mode(),
                    PhysicalGroupBy::new(vec![], vec![], masks, true),
                    aggregate.aggr_expr().to_vec(),
                    aggregate.filter_expr().to_vec(),
                    Arc::clone(aggregate.input()),
                    aggregate.input_schema(),
                )?;
                #[expect(deprecated)]
                let restored = restored.with_limit_options(aggregate.limit_options());
                if restored.limit_options() != aggregate.limit_options()
                    || restored.schema() != aggregate.schema()
                {
                    return plan_err!("cannot preserve empty grouping sets aggregate properties");
                }
                #[expect(deprecated)]
                if let Some(filter) = aggregate.dynamic_filter_expr() {
                    return Ok(Arc::new(
                        restored.with_dynamic_filter_expr(Arc::clone(filter))?,
                    ));
                }
                let generated = restored.dynamic_expressions_produced();
                if generated.is_empty() {
                    return Ok(Arc::new(restored));
                }
                // try_new may recreate a MIN/MAX filter removed by the optimizer.
                // The native post-pushdown hook clears it. Isolate the new filter
                // first: process-local IDs can collide with unrelated wire IDs.
                // Child replacement with Keep retains all other native properties.
                let input = Arc::clone(restored.input());
                let isolated = Arc::new(restored).replace_children(
                    vec![Arc::new(EmptyExec::new(input.schema()))],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
                )?;
                let result = isolated.handle_child_pushdown_result(
                    FilterPushdownPhase::Post,
                    ChildPushdownResult {
                        parent_filters: vec![],
                        self_filters: vec![
                            generated
                                .into_iter()
                                .map(PushedDownPredicate::unsupported)
                                .collect(),
                        ],
                    },
                    ctx.session_config().options(),
                )?;
                let restored = result
                    .updated_node
                    .ok_or_else(|| {
                        plan_datafusion_err!("cannot preserve absent aggregate dynamic filter")
                    })?
                    .replace_children(
                        vec![input],
                        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
                    )?;
                if !restored.dynamic_expressions_produced().is_empty() {
                    return plan_err!("cannot preserve absent aggregate dynamic filter");
                }
                Ok(restored)
            }
            NodeKind::Range(r#gen::RangeExecNode {
                start,
                end,
                step,
                num_partitions,
                schema,
                projection,
            }) => {
                let schema = try_decode_schema(&schema)?;
                let projection = self.try_decode_projection(&projection)?;
                Ok(Arc::new(RangeExec::try_new(
                    Range { start, end, step },
                    num_partitions as usize,
                    Arc::new(schema),
                    projection,
                )?))
            }
            NodeKind::ShowString(r#gen::ShowStringExecNode {
                input,
                names,
                limit,
                style,
                truncate,
                schema,
                timezone,
            }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(ShowStringExec::new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    names,
                    limit as usize,
                    ShowStringFormat::new(
                        self.try_decode_show_string_style(style)?,
                        truncate as usize,
                    )
                    .with_timezone(timezone.map(Arc::from)),
                    Arc::new(schema),
                )))
            }
            NodeKind::StageInput(r#gen::StageInputExecNode {
                input,
                eq_properties,
                partitioning,
                bounded,
            }) => {
                let eq_properties = match eq_properties {
                    Some(x) => self.try_decode_equivalence_properties(&x, ctx, proto_converter)?,
                    None => return plan_err!("no equivalence properties found for stage input"),
                };
                let partitioning = self.try_decode_partitioning(
                    &partitioning,
                    eq_properties.schema(),
                    ctx,
                    proto_converter,
                )?;
                let boundedness = if bounded {
                    Boundedness::Bounded
                } else {
                    Boundedness::Unbounded {
                        requires_infinite_memory: false,
                    }
                };
                let properties = Arc::new(PlanProperties::new(
                    eq_properties,
                    partitioning,
                    EmissionType::Both,
                    boundedness,
                ));
                let node = StageInputExec::new(input as usize, properties);
                Ok(Arc::new(node))
            }
            NodeKind::SystemTable(r#gen::SystemTableExecNode {
                table,
                projection,
                filters,
                fetch,
            }) => {
                let table: SystemTable =
                    serde_json::from_str(&table).map_err(|e| plan_datafusion_err!("{e}"))?;
                let schema = table.schema();
                let projection =
                    projection.map(|x| x.columns.into_iter().map(|c| c as usize).collect());
                let filters = filters
                    .iter()
                    .map(|expr| {
                        try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            expr,
                            &schema,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;
                let fetch = fetch.map(|x| x as usize);
                let node = SystemTableExec::try_new(table, projection, filters, fetch)?;
                Ok(Arc::new(node))
            }
            NodeKind::Tail(r#gen::TailExecNode { input, fetch }) => Ok(Arc::new(TailExec::new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                fetch as usize,
            ))),
            NodeKind::SchemaPivot(r#gen::SchemaPivotExecNode {
                input,
                names,
                schema,
            }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(SchemaPivotExec::new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    names,
                    Arc::new(schema),
                )))
            }
            NodeKind::MapPartitions(r#gen::MapPartitionsExecNode { input, udf, schema }) => {
                let Some(udf) = udf else {
                    return plan_err!("no UDF found for MapPartitionsExec");
                };
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(MapPartitionsExec::new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    self.try_decode_stream_udf(&udf)?,
                    Arc::new(schema),
                )))
            }
            NodeKind::Memory(r#gen::MemoryExecNode {
                partitions,
                schema,
                projection,
                show_sizes,
                sort_information,
                limit,
                output_partitioning,
            }) => {
                let schema = try_decode_schema(&schema)?;
                let partitions = partitions
                    .into_iter()
                    .map(|x| read_record_batches(&x))
                    .collect::<Result<Vec<_>>>()?;
                let projection =
                    projection.map(|x| x.columns.into_iter().map(|c| c as usize).collect());
                let sort_information = self.try_decode_lex_orderings(
                    &sort_information,
                    &schema,
                    ctx,
                    proto_converter,
                )?;
                let source =
                    MemorySourceConfig::try_new(&partitions, Arc::new(schema), projection)?
                        .with_show_sizes(show_sizes)
                        .try_with_sort_information(sort_information)?
                        .with_limit(limit.map(|x| x as usize));
                let scan = DataSourceExec::new(Arc::new(source));
                let scan = if output_partitioning.is_empty() {
                    scan
                } else {
                    let output_partitioning = self.try_decode_partitioning(
                        &output_partitioning,
                        &scan.schema(),
                        ctx,
                        proto_converter,
                    )?;
                    scan.with_partitioning(output_partitioning)
                };
                Ok(Arc::new(scan))
            }
            NodeKind::RemoteCheckpointWrite(r#gen::RemoteCheckpointWriteExecNode {
                input,
                object_store_url,
                prefix,
                storage_schema,
                input_ordering,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let prefix = object_store::path::Path::parse(prefix)
                    .map_err(|error| plan_datafusion_err!("invalid checkpoint prefix: {error}"))?;
                let storage_schema = Arc::new(try_decode_schema(&storage_schema)?);
                let input_ordering = input_ordering
                    .map(|ordering| {
                        self.try_decode_lex_ordering(
                            &ordering,
                            &input.schema(),
                            ctx,
                            proto_converter,
                        )
                    })
                    .transpose()?;
                Ok(Arc::new(RemoteCheckpointWriteExec::try_new(
                    input,
                    object_store_url,
                    prefix,
                    storage_schema,
                    input_ordering,
                )?))
            }
            NodeKind::RemoteCheckpointCommit(r#gen::RemoteCheckpointCommitExecNode {
                input,
                relation_id,
                object_store_url,
                prefix,
                logical_schema,
                storage_schema,
                output_partitioning,
                output_ordering,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let prefix = object_store::path::Path::parse(prefix)
                    .map_err(|error| plan_datafusion_err!("invalid checkpoint prefix: {error}"))?;
                let logical_schema = Arc::new(try_decode_schema(&logical_schema)?);
                let storage_schema = Arc::new(try_decode_schema(&storage_schema)?);
                let output_partitioning = self.try_decode_partitioning(
                    &output_partitioning,
                    &storage_schema,
                    ctx,
                    proto_converter,
                )?;
                let output_ordering = output_ordering
                    .map(|ordering| {
                        self.try_decode_lex_ordering(
                            &ordering,
                            &storage_schema,
                            ctx,
                            proto_converter,
                        )
                    })
                    .transpose()?;
                Ok(Arc::new(RemoteCheckpointCommitExec::new(
                    input,
                    relation_id,
                    object_store_url,
                    prefix,
                    logical_schema,
                    storage_schema,
                    output_partitioning,
                    output_ordering,
                )))
            }
            NodeKind::Values(r#gen::ValuesExecNode { data, schema }) => {
                let schema = try_decode_schema(&schema)?;
                let data = read_record_batches(&data)?;
                let source = MemorySourceConfig::try_new_from_batches(Arc::new(schema), data)?;
                Ok(source)
            }
            NodeKind::NdJson(r#gen::NdJsonExecNode {
                base_config,
                file_compression_type,
                temporal_options,
                newline_delimited,
            }) => {
                let file_compression_type: FileCompressionType =
                    self.try_decode_file_compression_type(file_compression_type)?;
                let base_config = try_decode_message(&base_config)?;
                let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
                let config_options = ctx.session_config().options();
                let source = SailJsonSource::new(table_schema)
                    .with_newline_delimited(newline_delimited.unwrap_or(true))
                    .with_session_timezone(session_time_zone(config_options).map(Arc::<str>::from))
                    .with_query_start(query_start(config_options))
                    .with_temporal_options(decode_file_temporal_options(temporal_options));
                let source = parse_protobuf_file_scan_config(
                    &base_config,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    proto_converter,
                    Arc::new(source),
                )?;
                let source = FileScanConfigBuilder::from(source)
                    .with_file_compression_type(file_compression_type)
                    .build();
                Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
            }
            NodeKind::Csv(r#gen::CsvExecNode {
                base_config,
                options,
                eq_filters,
                temporal_options,
            }) => {
                let base_config = try_decode_message(&base_config)?;
                let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
                let options = try_decode_message::<gen_datafusion_common::CsvOptions>(&options)?;
                let csv_options: CsvOptions = (&options).try_into()?;
                let file_compression_type: FileCompressionType = csv_options.compression.into();
                let eq_filters = eq_filters
                    .into_iter()
                    .map(|filter| {
                        let column_index = usize::try_from(filter.column_index).map_err(|_| {
                            plan_datafusion_err!(
                                "CSV eq filter column index out of range: {}",
                                filter.column_index
                            )
                        })?;
                        Ok((column_index, filter.value))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let config_options = ctx.session_config().options();
                let source = CsvSource::new(table_schema)
                    .with_csv_options(csv_options)
                    .with_eq_filters(eq_filters)
                    .with_session_timezone(session_time_zone(config_options).map(Arc::<str>::from))
                    .with_query_start(query_start(config_options))
                    .with_temporal_options(decode_file_temporal_options(temporal_options));
                let source = parse_protobuf_file_scan_config(
                    &base_config,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    proto_converter,
                    Arc::new(source),
                )?;
                let source = FileScanConfigBuilder::from(source)
                    .with_file_compression_type(file_compression_type)
                    .build();
                Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
            }
            NodeKind::Parquet(r#gen::ParquetExecNode {
                base_config,
                options,
                predicate,
                output_partitioning,
                struct_field_matching,
                cast_mode,
                virtual_columns,
                file_validators,
                immutable_files,
            }) => {
                let mut base_config = try_decode_message(&base_config)?;
                let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
                let virtual_columns = virtual_columns
                    .iter()
                    .map(|column| try_decode_field_ref(column))
                    .collect::<Result<Vec<_>>>()?;
                let mut names = table_schema
                    .table_schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect::<std::collections::HashSet<_>>();
                for field in &virtual_columns {
                    datafusion::datasource::physical_plan::parquet::ParquetVirtualColumn::try_from(
                        field,
                    )?;
                    if !names.insert(field.name().clone()) {
                        return plan_err!("Duplicate Parquet virtual column '{}'", field.name());
                    }
                }
                let table_schema = TableSchema::builder(Arc::clone(table_schema.file_schema()))
                    .with_table_partition_cols(table_schema.table_partition_cols().clone())
                    .with_virtual_columns(virtual_columns)
                    .build();
                // DataFusion's base config omits virtual fields, but expression
                // decoding needs the complete file/partition/virtual schema.
                base_config.schema = Some(table_schema.table_schema().as_ref().try_into()?);
                let predicate_schema = Arc::clone(table_schema.table_schema());
                let options =
                    try_decode_message::<gen_datafusion_common::TableParquetOptions>(&options)?;
                let options: TableParquetOptions = (&options).try_into()?;
                let predicate = predicate
                    .map(|predicate| {
                        try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &predicate,
                            predicate_schema.as_ref(),
                        )
                    })
                    .transpose()?;
                let object_store_url = match base_config.object_store_url.is_empty() {
                    false => datafusion::execution::object_store::ObjectStoreUrl::parse(
                        &base_config.object_store_url,
                    )?,
                    true => datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
                };
                let store = ctx.runtime_env().object_store(&object_store_url)?;
                let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
                let cast_mode = Self::try_decode_schema_evolution_cast_mode(cast_mode)?;
                let scoped_reader: Arc<dyn ParquetFileReaderFactory> = Arc::new(
                    ScopedParquetFileReaderFactory::new(
                        store,
                        &object_store_url,
                        ctx,
                        metadata_cache,
                    )
                    .with_immutable_files(immutable_files),
                );
                let reader_factory: Arc<dyn ParquetFileReaderFactory> =
                    if cast_mode == SchemaEvolutionCastMode::Parquet {
                        Arc::new(
                            sail_data_source::formats::parquet::ListingParquetReaderFactory(
                                scoped_reader,
                            ),
                        )
                    } else if sail_data_source::formats::parquet::schema_contains_float_or_variant(
                        table_schema.file_schema(),
                    ) {
                        Arc::new(
                            sail_data_source::formats::parquet::FloatSafeParquetReaderFactory(
                                scoped_reader,
                            ),
                        )
                    } else {
                        scoped_reader
                    };
                let mut source = with_parquet_options(ParquetSource::new(table_schema), options)
                    .with_parquet_file_reader_factory(reader_factory);
                if let Some(predicate) = predicate {
                    source = source.with_predicate(predicate);
                }
                let mut source = parse_protobuf_file_scan_config(
                    &base_config,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    proto_converter,
                    Arc::new(source),
                )?;
                if !file_validators.is_empty() {
                    if file_validators.len() != source.file_groups.len() {
                        return plan_err!(
                            "ParquetExecNode file_validators group count ({}) does not match file_groups ({})",
                            file_validators.len(),
                            source.file_groups.len()
                        );
                    }
                    for (group, group_validators) in
                        source.file_groups.iter_mut().zip(file_validators)
                    {
                        if group_validators.files.len() != group.len() {
                            return plan_err!(
                                "ParquetExecNode file_validators file count ({}) does not match file group ({})",
                                group_validators.files.len(),
                                group.len()
                            );
                        }
                        for (idx, validator) in group_validators.files.into_iter().enumerate() {
                            group[idx].object_meta.e_tag = validator.e_tag;
                            group[idx].object_meta.version = validator.version;
                        }
                    }
                }
                if immutable_files {
                    for group in &mut source.file_groups {
                        for idx in 0..group.len() {
                            group[idx]
                                .extensions
                                .insert(sail_common_datafusion::scan::ImmutableParquetFile);
                        }
                    }
                }
                let struct_field_matching =
                    Self::try_decode_struct_field_matching(struct_field_matching)?;
                let adapter_factory =
                    SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::with_cast_mode(
                        struct_field_matching,
                        cast_mode,
                    );
                let source = FileScanConfigBuilder::from(source)
                    .with_expr_adapter(Some(Arc::new(adapter_factory)))
                    .build();
                let scan = DataSourceExec::new(Arc::new(source));
                let scan = if output_partitioning.is_empty() {
                    scan
                } else {
                    let output_partitioning = self.try_decode_partitioning(
                        &output_partitioning,
                        &scan.schema(),
                        ctx,
                        proto_converter,
                    )?;
                    scan.with_partitioning(output_partitioning)
                };
                Ok(Arc::new(scan))
            }
            NodeKind::Arrow(r#gen::ArrowExecNode {
                base_config,
                struct_field_matching,
                stream,
            }) => {
                let base_config = try_decode_message(&base_config)?;
                let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
                let field_matching = Self::try_decode_struct_field_matching(struct_field_matching)?;
                let source = if stream {
                    ArrowSource::new_stream_file_source(table_schema)
                } else {
                    ArrowSource::new_file_source(table_schema)
                };
                let source = parse_protobuf_file_scan_config(
                    &base_config,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    proto_converter,
                    Arc::new(source.with_field_matching(field_matching)),
                )?;
                Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
            }
            NodeKind::Text(r#gen::TextExecNode {
                base_config,
                file_compression_type,
                whole_text,
                line_sep,
            }) => {
                let file_compression_type: FileCompressionType =
                    self.try_decode_file_compression_type(file_compression_type)?;
                let line_sep: Option<u8> = match line_sep {
                    None => None,
                    Some(bytes) if bytes.is_empty() => None,
                    Some(bytes) if bytes.len() == 1 => Some(bytes[0]),
                    Some(bytes) => {
                        return plan_err!(
                            "try_decode: line separator must be a single byte or empty, got: {bytes:?}"
                        );
                    }
                };
                let base_config = try_decode_message(&base_config)?;
                let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
                let source = parse_protobuf_file_scan_config(
                    &base_config,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    proto_converter,
                    Arc::new(TextSource::new(table_schema, whole_text, line_sep)),
                )?;
                let source = FileScanConfigBuilder::from(source)
                    .with_file_compression_type(file_compression_type)
                    .build();
                Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
            }
            NodeKind::BinarySource(r#gen::BinarySourceExecNode { base_config }) => {
                let base_config = try_decode_message(&base_config)?;
                let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
                let source = parse_protobuf_file_scan_config(
                    &base_config,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    proto_converter,
                    Arc::new(BinarySource::new(table_schema)),
                )?;
                let source = FileScanConfigBuilder::from(source).build();
                Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
            }
            NodeKind::IcebergImported(r#gen::IcebergImportedExecNode {
                base_config,
                format,
                schema_evolution,
            }) => {
                if format != "avro" {
                    return plan_err!("Unsupported imported Iceberg file format: {format}");
                }
                let base_config = try_decode_message(&base_config)?;
                let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
                let source = parse_protobuf_file_scan_config(
                    &base_config,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    proto_converter,
                    Arc::new(IcebergImportedFileSource::new(table_schema)),
                )?;
                let source = if schema_evolution {
                    FileScanConfigBuilder::from(source)
                        .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
                        .build()
                } else {
                    source
                };
                Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
            }
            NodeKind::Avro(r#gen::AvroExecNode {
                base_config,
                struct_field_matching,
            }) => {
                let base_config = try_decode_message(&base_config)?;
                let table_schema = FileScanConfig::parse_table_schema_from_proto(&base_config)?;
                let field_matching = Self::try_decode_struct_field_matching(struct_field_matching)?;
                let source = parse_protobuf_file_scan_config(
                    &base_config,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    proto_converter,
                    Arc::new(AvroSource::new(table_schema).with_field_matching(field_matching)),
                )?;
                Ok(Arc::new(DataSourceExec::new(Arc::new(source))))
            }
            NodeKind::WorkTable(r#gen::WorkTableExecNode { name, schema }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(WorkTableExec::new(name, Arc::new(schema), None)?))
            }
            NodeKind::RecursiveQuery(r#gen::RecursiveQueryExecNode {
                name,
                static_term,
                recursive_term,
                is_distinct,
                output_schema,
            }) => {
                let static_term = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &static_term,
                )?;
                let recursive_term = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &recursive_term,
                )?;
                let output_schema = Arc::new(try_decode_schema(&output_schema)?);
                Ok(Arc::new(RecursiveQueryExec::try_new(
                    name,
                    output_schema,
                    static_term,
                    recursive_term,
                    is_distinct,
                )?))
            }
            NodeKind::SortMergeJoin(r#gen::SortMergeJoinExecNode {
                left,
                right,
                on,
                filter,
                join_type,
                sort_options,
                null_equals_null,
            }) => {
                let left =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &left)?;
                let right =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &right)?;
                let on = on
                    .into_iter()
                    .map(|join_on| {
                        let left = try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &join_on.left,
                            &left.schema(),
                        )?;
                        let right = try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &join_on.right,
                            &right.schema(),
                        )?;
                        Ok((left, right))
                    })
                    .collect::<Result<_>>()?;
                let filter = if let Some(join_filter) = filter {
                    let schema = try_decode_schema(&join_filter.schema)?;
                    let expression = try_decode_physical_expr_with_converter(
                        ctx,
                        self,
                        proto_converter,
                        &join_filter.expression,
                        &schema,
                    )?;
                    let column_indices = join_filter
                        .column_indices
                        .into_iter()
                        .map(|idx| {
                            let side = gen_datafusion_common::JoinSide::from_str_name(&idx.side)
                                .ok_or_else(|| {
                                    plan_datafusion_err!("invalid join side: {}", idx.side)
                                })?;
                            let side: JoinSide = side.into();
                            Ok(ColumnIndex {
                                index: idx.index as usize,
                                side,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Some(JoinFilter::new(
                        expression,
                        column_indices,
                        Arc::new(schema),
                    ))
                } else {
                    None
                };
                let join_type = ProtoJoinType::from_str_name(&join_type)
                    .ok_or_else(|| plan_datafusion_err!("invalid join type: {}", join_type))?;
                let join_type = datafusion::common::JoinType::from(join_type);
                let sort_options: Vec<SortOptions> = sort_options
                    .into_iter()
                    .map(|opt| SortOptions {
                        descending: opt.descending,
                        nulls_first: opt.nulls_first,
                    })
                    .collect();
                let null_equality = if null_equals_null {
                    datafusion::common::NullEquality::NullEqualsNull
                } else {
                    datafusion::common::NullEquality::NullEqualsNothing
                };
                Ok(Arc::new(SortMergeJoinExec::try_new(
                    left,
                    right,
                    on,
                    filter,
                    join_type,
                    sort_options,
                    null_equality,
                )?))
            }
            NodeKind::PartitionedTopK(r#gen::PartitionedTopKExecNode {
                expr,
                partition_prefix_len,
                fetch,
                window_fn_kind,
                ranking_field,
            }) => {
                let [input] = inputs else {
                    return plan_err!(
                        "PartitionedTopKExec requires exactly one input, got {}",
                        inputs.len()
                    );
                };
                let expr = expr.ok_or_else(|| {
                    plan_datafusion_err!("PartitionedTopKExec is missing its sort ordering")
                })?;
                let expr = self.try_decode_lex_ordering(
                    &expr,
                    input.schema().as_ref(),
                    ctx,
                    proto_converter,
                )?;
                let window_fn_kind =
                    Self::try_decode_partitioned_top_k_window_fn_kind(window_fn_kind)?;
                let partition_prefix_len = usize::try_from(partition_prefix_len).map_err(|_| {
                    plan_datafusion_err!(
                        "PartitionedTopKExec partition prefix length is too large: {partition_prefix_len}"
                    )
                })?;
                let fetch = usize::try_from(fetch).map_err(|_| {
                    plan_datafusion_err!("PartitionedTopKExec fetch is too large: {fetch}")
                })?;
                if fetch == 0 {
                    return plan_err!("PartitionedTopKExec fetch must be greater than zero");
                }
                if partition_prefix_len == 0 || partition_prefix_len >= expr.len() {
                    return plan_err!(
                        "PartitionedTopKExec partition prefix length must be between 1 and {}, got {partition_prefix_len}",
                        expr.len().saturating_sub(1)
                    );
                }
                let mut top_k = PartitionedTopKExec::try_new(
                    Arc::clone(input),
                    expr,
                    partition_prefix_len,
                    fetch,
                    window_fn_kind,
                )?;
                if let Some(ranking_field) = ranking_field {
                    top_k = top_k.with_ranking_field(try_decode_field_ref(&ranking_field)?)?;
                }
                Ok(Arc::new(top_k))
            }
            NodeKind::DeltaWriter(delta_writer) => {
                let r#gen::DeltaWriterExecNode {
                    input,
                    table_url,
                    options,
                    sink_schema,
                    partition_columns,
                    table_exists,
                    sink_mode,
                    metadata_configuration,
                    write_context,
                } = *delta_writer;
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let sink_schema = try_decode_schema(&sink_schema)?;
                let sink_mode = match sink_mode {
                    Some(mode) => mode,
                    None => return plan_err!("Missing sink_mode"),
                };
                let sink_mode = self.try_decode_physical_sink_mode(&sink_mode)?;

                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
                let options =
                    serde_json::from_str(&options).map_err(|e| plan_datafusion_err!("{e}"))?;
                let write_context = match write_context {
                    Some(write_context) => self.try_decode_delta_write_context(&write_context)?,
                    None => return plan_err!("Missing write_context for DeltaWriterExec"),
                };

                Ok(Arc::new(DeltaWriterExec::new(
                    input,
                    table_url,
                    options,
                    metadata_configuration,
                    partition_columns,
                    sink_mode,
                    table_exists,
                    Arc::new(sink_schema),
                    write_context,
                )?))
            }
            NodeKind::DeltaCommit(r#gen::DeltaCommitExecNode {
                input,
                table_url,
                partition_columns,
                table_exists,
                sink_schema,
                sink_mode,
                user_metadata,
                commit_context,
                lakehouse_table_json,
                output,
                staged_create,
                table_replacement_json,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let sink_schema = try_decode_schema(&sink_schema)?;
                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;

                let sink_mode = if let Some(sink_mode) = sink_mode {
                    self.try_decode_physical_sink_mode(&sink_mode)?
                } else {
                    return plan_err!("Missing sink_mode for DeltaCommitExec");
                };
                let commit_context = match commit_context {
                    Some(commit_context) => {
                        self.try_decode_delta_commit_context(&commit_context)?
                    }
                    None => return plan_err!("Missing commit_context for DeltaCommitExec"),
                };

                let lakehouse_table = self.try_decode_lakehouse_table(&lakehouse_table_json)?;
                let staged_create = staged_create.map(|staged| {
                    let r#gen::DeltaStagedCreate {
                        catalog_table,
                        location,
                        staging_table_id,
                        comment,
                        ignore_if_exists,
                        staging_context,
                    } = *staged;
                    DeltaStagedCreate {
                        catalog_table,
                        location,
                        staging_table_id,
                        staging_context,
                        comment,
                        ignore_if_exists,
                    }
                });
                let table_replacement = table_replacement_json
                    .map(|json| {
                        serde_json::from_str::<sail_common_datafusion::catalog::TableReplacement>(
                            &json,
                        )
                    })
                    .transpose()
                    .map_err(|e| {
                        plan_datafusion_err!(
                            "failed to decode DeltaCommitExec table_replacement: {e}"
                        )
                    })?;
                Ok(Arc::new(
                    DeltaCommitExec::new(
                        input,
                        table_url,
                        partition_columns,
                        table_exists,
                        Arc::new(sink_schema),
                        sink_mode,
                        user_metadata,
                        commit_context,
                        lakehouse_table,
                    )
                    .with_output(Self::try_decode_command_output(output)?)
                    .with_staged_create(staged_create)
                    .with_table_replacement(table_replacement),
                ))
            }
            NodeKind::DeltaScanByAdds(r#gen::DeltaScanByAddsExecNode {
                input,
                table_url,
                table_id,
                table_schema,
                output_schema,
                scan_config_json,
                projection,
                limit,
                pushdown_filter,
                version,
                statistics,
                catalog_managed_commits_json,
                input_file_projection,
                preserve_file_groups,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
                let table_schema = Arc::new(try_decode_schema(&table_schema)?);
                let output_schema = if let Some(schema_bytes) = output_schema {
                    Arc::new(try_decode_schema(&schema_bytes)?)
                } else {
                    Arc::clone(&table_schema)
                };
                let scan_config: sail_delta_lake::datasource::DeltaScanConfig =
                    if scan_config_json.is_empty() {
                        sail_delta_lake::datasource::DeltaScanConfig::default()
                    } else {
                        serde_json::from_str(&scan_config_json).map_err(|e| {
                            plan_datafusion_err!("failed to decode Delta scan config: {e}")
                        })?
                    };
                let projection = projection
                    .map(|p| self.try_decode_projection(&p.columns))
                    .transpose()
                    .map_err(|_| {
                        plan_datafusion_err!("invalid projection for DeltaScanByAddsExec")
                    })?;
                let limit = limit
                    .map(usize::try_from)
                    .transpose()
                    .map_err(|_| plan_datafusion_err!("invalid limit for DeltaScanByAddsExec"))?;
                let pushdown_filter = if let Some(pred_bytes) = pushdown_filter {
                    let filter_schema =
                        Self::delta_pushdown_filter_schema(&table_schema, &scan_config);
                    let predicate = try_decode_physical_expr_with_converter(
                        ctx,
                        self,
                        proto_converter,
                        &pred_bytes,
                        filter_schema.as_ref(),
                    )?;
                    Some(predicate)
                } else {
                    None
                };
                let input_file_projection = self.try_decode_physical_projection_exprs(
                    &input_file_projection,
                    &output_schema,
                    ctx,
                    proto_converter,
                )?;
                let statistics = statistics
                    .as_ref()
                    .map(|bytes| self.try_decode_statistics(bytes))
                    .transpose()?;
                let catalog_managed_commits = if catalog_managed_commits_json.is_empty() {
                    None
                } else {
                    Some(self.try_decode_json(
                        &catalog_managed_commits_json,
                        "Delta catalog-managed commit set",
                    )?)
                };
                let scan = DeltaScanByAddsExec::new(
                    input,
                    table_url,
                    table_id,
                    version,
                    table_schema,
                    output_schema,
                    scan_config,
                    projection,
                    limit,
                    pushdown_filter,
                    catalog_managed_commits,
                )
                .with_input_file_projection(input_file_projection)?
                .with_output_statistics(statistics);
                Ok(Arc::new(if preserve_file_groups {
                    scan.preserve_file_groups()
                } else {
                    scan
                }))
            }
            NodeKind::DeltaDiscovery(r#gen::DeltaDiscoveryExecNode {
                table_url,
                version,
                input,
                input_partition_columns,
                input_partition_scan,
            }) => {
                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
                let input = input
                    .ok_or_else(|| plan_datafusion_err!("Missing input for DeltaDiscoveryExec"))?;
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(DeltaDiscoveryExec::new(
                    input,
                    table_url,
                    version,
                    input_partition_columns,
                    input_partition_scan,
                )?))
            }
            NodeKind::DeltaMetadataStats(r#gen::DeltaMetadataStatsExecNode {
                input,
                stats_schema,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let stats_schema = Arc::new(try_decode_schema(&stats_schema)?);
                Ok(Arc::new(DeltaMetadataStatsExec::new(input, stats_schema)))
            }
            NodeKind::DeltaRemoveActions(r#gen::DeltaRemoveActionsExecNode {
                input,
                partition_value_columns_json,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let partition_value_columns = partition_value_columns_json
                    .as_deref()
                    .map(serde_json::from_str::<Vec<PhysicalPartitionColumn>>)
                    .transpose()
                    .map_err(|e| plan_datafusion_err!("{e}"))?;
                Ok(Arc::new(DeltaRemoveActionsExec::try_new(
                    input,
                    partition_value_columns,
                )?))
            }
            NodeKind::DeltaLogReplay(r#gen::DeltaLogReplayExecNode {
                table_url,
                version,
                checkpoint_files,
                commit_files,
                replay_input,
                legacy_int96_stats_paths,
            }) => {
                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
                let legacy_int96_stats_paths: Vec<Vec<String>> = legacy_int96_stats_paths
                    .into_iter()
                    .map(|path| path.segments)
                    .collect();
                match replay_input.ok_or_else(|| {
                    plan_datafusion_err!("Delta log replay requires a replay input")
                })? {
                    r#gen::delta_log_replay_exec_node::ReplayInput::HashInputs(inputs) => {
                        let checkpoint_input = try_decode_physical_plan_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &inputs.checkpoint_input,
                        )?;
                        let commits_input = try_decode_physical_plan_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &inputs.commits_input,
                        )?;
                        Ok(Arc::new(
                            DeltaLogReplayExec::try_new_hash(
                                checkpoint_input,
                                commits_input,
                                table_url,
                                version,
                                checkpoint_files,
                                commit_files,
                            )?
                            .with_legacy_int96_stats_paths(legacy_int96_stats_paths),
                        ))
                    }
                    r#gen::delta_log_replay_exec_node::ReplayInput::SortInput(input) => {
                        let input = try_decode_physical_plan_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &input,
                        )?;
                        Ok(Arc::new(
                            DeltaLogReplayExec::new(
                                input,
                                table_url,
                                version,
                                checkpoint_files,
                                commit_files,
                            )
                            .with_legacy_int96_stats_paths(legacy_int96_stats_paths),
                        ))
                    }
                    r#gen::delta_log_replay_exec_node::ReplayInput::HashCommitsInput(input) => {
                        let commits = try_decode_physical_plan_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &input,
                        )?;
                        Ok(Arc::new(
                            DeltaLogReplayExec::new_hash_commits(
                                commits,
                                table_url,
                                version,
                                checkpoint_files,
                                commit_files,
                            )
                            .with_legacy_int96_stats_paths(legacy_int96_stats_paths),
                        ))
                    }
                }
            }
            NodeKind::ConsoleSink(r#gen::ConsoleSinkExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(ConsoleSinkExec::new(input)))
            }
            NodeKind::NoopSink(r#gen::NoopSinkExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(NoopSinkExec::new(input)))
            }
            NodeKind::SocketSource(r#gen::SocketSourceExecNode {
                host,
                port,
                max_batch_size,
                timeout_sec,
                schema,
                projection,
            }) => {
                let options = SocketReadOptions {
                    host,
                    port: u16::try_from(port)
                        .map_err(|_| plan_datafusion_err!("invalid port for socket source"))?,
                    max_batch_size: usize::try_from(max_batch_size).map_err(|_| {
                        plan_datafusion_err!("invalid max batch size for socket source")
                    })?,
                    timeout_sec,
                };
                let schema = try_decode_schema(&schema)?;
                let projection = self.try_decode_projection(&projection)?;
                Ok(Arc::new(SocketSourceExec::try_new(
                    options,
                    Arc::new(schema),
                    projection,
                )?))
            }
            NodeKind::RateSource(r#gen::RateSourceExecNode {
                rows_per_second,
                num_partitions,
                schema,
                projection,
            }) => {
                let options = RateReadOptions {
                    rows_per_second: usize::try_from(rows_per_second).map_err(|_| {
                        plan_datafusion_err!("invalid rows per second for rate source")
                    })?,
                    num_partitions: usize::try_from(num_partitions).map_err(|_| {
                        plan_datafusion_err!("invalid number of partitions for rate source")
                    })?,
                };
                let projection = self.try_decode_projection(&projection)?;
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(RateSourceExec::try_new(
                    options,
                    Arc::new(schema),
                    projection,
                )?))
            }
            NodeKind::ArrowSink(r#gen::ArrowSinkExecNode {
                base_config,
                compression,
                compression_level,
                alignment,
                sort_order,
            }) => {
                let [input] = inputs else {
                    return plan_err!("Arrow sink expects exactly one input, got {}", inputs.len());
                };
                let config: datafusion_proto::protobuf::FileSinkConfig =
                    try_decode_message(&base_config)?;
                let config = FileSinkConfig::try_from(&config)?;
                if config.output_schema != input.schema() {
                    return plan_err!("Arrow sink schema does not match its input");
                }
                let options = ArrowOptions {
                    compression: compression.parse()?,
                    compression_level,
                    alignment: usize::try_from(alignment)
                        .map_err(|_| plan_datafusion_err!("invalid Arrow sink alignment"))?,
                };
                let sink = ArrowSink::try_new(config, options)?;
                let sort_order =
                    self.decode_sink_sort_order(sort_order, &input.schema(), ctx, proto_converter)?;
                Ok(Arc::new(DataSinkExec::new(
                    Arc::clone(input),
                    Arc::new(sink),
                    sort_order,
                )))
            }
            NodeKind::AvroSink(r#gen::AvroSinkExecNode {
                base_config,
                sort_order,
            }) => {
                let [input] = inputs else {
                    return plan_err!("Avro sink expects exactly one input, got {}", inputs.len());
                };
                let config: datafusion_proto::protobuf::FileSinkConfig =
                    try_decode_message(&base_config)?;
                let config = FileSinkConfig::try_from(&config)?;
                if config.output_schema != input.schema() {
                    return plan_err!("Avro sink schema does not match its input");
                }
                let sink = AvroSink::try_new(config)?;
                let sort_order =
                    self.decode_sink_sort_order(sort_order, &input.schema(), ctx, proto_converter)?;
                Ok(Arc::new(DataSinkExec::new(
                    Arc::clone(input),
                    Arc::new(sink),
                    sort_order,
                )))
            }
            NodeKind::SparkCsvSink(r#gen::SparkCsvSinkExecNode {
                sink,
                sort_order,
                temporal_options,
            }) => {
                let [input] = inputs else {
                    return plan_err!(
                        "Spark CSV sink expects exactly one input, got {}",
                        inputs.len()
                    );
                };
                let proto_sink: datafusion_proto::protobuf::CsvSink = try_decode_message(&sink)?;
                let inner = CsvSink::try_from(&proto_sink)?;
                let sort_order =
                    self.decode_sink_sort_order(sort_order, &input.schema(), ctx, proto_converter)?;
                let sink = SparkCsvSink::new(Arc::new(inner))
                    .with_temporal_options(decode_file_temporal_options(temporal_options));
                Ok(Arc::new(DataSinkExec::new(
                    Arc::clone(input),
                    Arc::new(sink),
                    sort_order,
                )))
            }
            NodeKind::SparkJsonSink(r#gen::SparkJsonSinkExecNode {
                sink,
                sort_order,
                temporal_options,
            }) => {
                let [input] = inputs else {
                    return plan_err!(
                        "Spark JSON sink expects exactly one input, got {}",
                        inputs.len()
                    );
                };
                let proto_sink: datafusion_proto::protobuf::JsonSink = try_decode_message(&sink)?;
                let inner = JsonSink::try_from(&proto_sink)?;
                let sort_order =
                    self.decode_sink_sort_order(sort_order, &input.schema(), ctx, proto_converter)?;
                let sink = SparkJsonSink::new(Arc::new(inner))
                    .with_temporal_options(decode_file_temporal_options(temporal_options));
                Ok(Arc::new(DataSinkExec::new(
                    Arc::clone(input),
                    Arc::new(sink),
                    sort_order,
                )))
            }
            NodeKind::TextSink(r#gen::TextSinkExecNode {
                input,
                base_config,
                schema,
                line_sep,
                compression_type_variant,
                sort_order,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let schema = try_decode_schema(&schema)?;
                let compression_type_variant =
                    self.try_decode_compression_type_variant(compression_type_variant)?;
                let line_sep = if line_sep.len() == 1 {
                    line_sep[0]
                } else {
                    return plan_err!(
                        "try_decode: line separator must be a single byte, got: {line_sep:?}"
                    );
                };
                let file_sink_config: datafusion_proto::protobuf::FileSinkConfig =
                    try_decode_message(&base_config)?;
                let file_sink_config = FileSinkConfig::try_from(&file_sink_config)?;
                let writer_options = TextWriterOptions::new(line_sep, compression_type_variant);
                let data_sink = TextSink::new(file_sink_config, writer_options);
                let sort_order =
                    self.decode_sink_sort_order(sort_order, &schema, ctx, proto_converter)?;
                Ok(Arc::new(DataSinkExec::new(
                    input,
                    Arc::new(data_sink),
                    sort_order,
                )))
            }
            NodeKind::FileDelete(r#gen::FileDeleteExecNode {
                object_store_url,
                path,
            }) => {
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let path = object_store::path::Path::parse(path)
                    .map_err(|e| plan_datafusion_err!("invalid file delete path: {e}"))?;
                Ok(Arc::new(FileDeleteExec::new(object_store_url, path)))
            }
            NodeKind::ParquetWrite(r#gen::ParquetWriteExecNode {
                input,
                object_store_url,
                table_path,
                write_id,
                partition_columns,
                options,
                file_suffix,
                ordering,
                write_sorting_columns,
                max_open_files_per_task,
                schema,
                max_records_per_file,
                partition_time_zone,
                partition_ansi_mode,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let table_path = object_store::path::Path::parse(table_path)
                    .map_err(|e| plan_datafusion_err!("invalid Parquet write path: {e}"))?;
                let write_id = uuid::Uuid::try_parse(&write_id)
                    .map_err(|e| plan_datafusion_err!("invalid Parquet write ID: {e}"))?;
                let options =
                    try_decode_message::<gen_datafusion_common::TableParquetOptions>(&options)?;
                let options: TableParquetOptions = (&options).try_into()?;
                let ordering = ordering
                    .map(|ordering| {
                        self.try_decode_lex_ordering(
                            &ordering,
                            &input.schema(),
                            ctx,
                            proto_converter,
                        )
                    })
                    .transpose()?;
                let max_open_files_per_task =
                    std::num::NonZeroUsize::new(max_open_files_per_task as usize).ok_or_else(
                        || plan_datafusion_err!("invalid number of open files for Parquet write"),
                    )?;
                Ok(Arc::new(
                    ParquetWriteExec::try_new(
                        input,
                        object_store_url,
                        table_path,
                        write_id,
                        partition_columns,
                        options,
                        file_suffix,
                        ordering,
                        write_sorting_columns,
                        max_open_files_per_task,
                    )?
                    .try_with_schema(Arc::new(try_decode_schema(&schema)?))?
                    .with_partition_format(partition_time_zone, partition_ansi_mode.unwrap_or(true))
                    .with_max_records_per_file(max_records_per_file),
                ))
            }
            NodeKind::FileWriteCommit(file_write_commit) => {
                let r#gen::FileWriteCommitExecNode {
                    input,
                    object_store_url,
                    table_path,
                    write_id,
                    overwrite,
                    write_success_file,
                    overwrite_mode,
                    overwrite_static_prefix,
                    catalog_commit,
                } = *file_write_commit;
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let table_path = object_store::path::Path::parse(table_path)
                    .map_err(|e| plan_datafusion_err!("invalid file write commit path: {e}"))?;
                let write_id = uuid::Uuid::try_parse(&write_id)
                    .map_err(|e| plan_datafusion_err!("invalid file write commit ID: {e}"))?;
                let overwrite_mode = try_decode_file_write_overwrite_mode(
                    overwrite_mode,
                    overwrite_static_prefix,
                    overwrite,
                )?;
                let catalog_commit = self.decode_catalog_file_commit(catalog_commit);
                Ok(Arc::new(
                    FileWriteCommitExec::new(input, object_store_url, table_path, write_id)
                        .with_overwrite_mode(overwrite_mode)
                        .with_success_file(write_success_file)
                        .with_catalog_commit(catalog_commit),
                ))
            }
            NodeKind::StagedFileWrite(r#gen::StagedFileWriteExecNode {
                input,
                object_store_url,
                staging_path,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let staging_path = object_store::path::Path::parse(staging_path)
                    .map_err(|e| plan_datafusion_err!("invalid staged file write path: {e}"))?;
                Ok(Arc::new(StagedFileWriteExec::new(
                    input,
                    object_store_url,
                    staging_path,
                )))
            }
            NodeKind::StagedFileWriteCommit(staged_file_write_commit) => {
                let r#gen::StagedFileWriteCommitExecNode {
                    input,
                    object_store_url,
                    table_path,
                    write_id,
                    overwrite_mode,
                    overwrite_static_prefix,
                    catalog_commit,
                } = *staged_file_write_commit;
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let table_path = object_store::path::Path::parse(table_path).map_err(|e| {
                    plan_datafusion_err!("invalid staged file write commit path: {e}")
                })?;
                let write_id = uuid::Uuid::try_parse(&write_id).map_err(|e| {
                    plan_datafusion_err!("invalid staged file write commit ID: {e}")
                })?;
                let overwrite_mode = try_decode_file_write_overwrite_mode(
                    overwrite_mode,
                    overwrite_static_prefix,
                    false,
                )?;
                let catalog_commit = self.decode_catalog_file_commit(catalog_commit);
                Ok(Arc::new(StagedFileWriteCommitExec::new(
                    input,
                    object_store_url,
                    table_path,
                    write_id,
                    overwrite_mode,
                    catalog_commit,
                )))
            }
            NodeKind::HivePartitionWrite(r#gen::HivePartitionWriteExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(HivePartitionWriteExec::new(input)))
            }
            NodeKind::StreamCollector(r#gen::StreamCollectorExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(StreamCollectorExec::try_new(input)?))
            }
            NodeKind::StreamLimit(r#gen::StreamLimitExecNode { input, skip, fetch }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let skip = usize::try_from(skip)
                    .map_err(|_| plan_datafusion_err!("invalid skip value for StreamLimitExec"))?;
                let fetch = fetch
                    .map(usize::try_from)
                    .transpose()
                    .map_err(|_| plan_datafusion_err!("invalid fetch value for StreamLimitExec"))?;
                Ok(Arc::new(StreamLimitExec::try_new(input, skip, fetch)?))
            }
            NodeKind::StreamFilter(r#gen::StreamFilterExecNode { input, predicate }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let predicate = try_decode_physical_expr_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &predicate,
                    &input.schema(),
                )?;
                Ok(Arc::new(StreamFilterExec::try_new(input, predicate)?))
            }
            NodeKind::StreamSourceAdapter(r#gen::StreamSourceAdapterExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(StreamSourceAdapterExec::new(input)))
            }
            NodeKind::MergeCardinalityCheck(r#gen::MergeCardinalityCheckExecNode {
                input,
                target_row_id_col,
                target_present_col,
                source_present_col,
            }) => Ok(Arc::new(MergeCardinalityCheckExec::new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                target_row_id_col,
                target_present_col,
                source_present_col,
            )?)),
            NodeKind::IdentityGenerate(r#gen::IdentityGenerateExecNode {
                input,
                columns,
                allocation_partitions,
            }) => {
                let columns = columns
                    .into_iter()
                    .map(|column| {
                        Ok(
                            sail_physical_plan::identity_generate::IdentityGenerateColumn {
                                output: column.output,
                                column_name: column.column_name,
                                mask: column.mask_index.map(usize::try_from).transpose().map_err(
                                    |_| plan_datafusion_err!("identity mask index too large"),
                                )?,
                                start: column.start,
                                step: column.step,
                                high_water_mark: column.high_water_mark,
                            },
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(
                    sail_physical_plan::identity_generate::IdentityGenerateExec::try_new(
                        try_decode_physical_plan_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &input,
                        )?,
                        columns,
                        Some(usize::try_from(allocation_partitions).map_err(|_| {
                            plan_datafusion_err!("identity partition count too large")
                        })?),
                    )?,
                ))
            }
            NodeKind::MonotonicId(r#gen::MonotonicIdExecNode {
                input,
                column_name,
                schema,
            }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(MonotonicIdExec::try_new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    column_name,
                    Arc::new(schema),
                )?))
            }
            NodeKind::SparkPartitionId(r#gen::SparkPartitionIdExecNode {
                input,
                column_name,
                schema,
            }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(SparkPartitionIdExec::try_new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    column_name,
                    Arc::new(schema),
                )?))
            }
            NodeKind::RangePartitionResample(r#gen::RangePartitionResampleExecNode {
                input,
                fraction,
                partitions,
            }) => Ok(Arc::new(RangePartitionResampleExec::try_new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                fraction,
                partitions
                    .into_iter()
                    .map(|p| usize::try_from(p).map_err(|e| plan_datafusion_err!("{e}")))
                    .collect::<Result<Vec<_>>>()?,
            )?)),
            NodeKind::RangePartitionSample(r#gen::RangePartitionSampleExecNode {
                input,
                sample_size,
            }) => Ok(Arc::new(RangePartitionSampleExec::try_new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                usize::try_from(sample_size).map_err(|e| plan_datafusion_err!("{e}"))?,
            )?)),
            NodeKind::RangeSplitPoints(r#gen::RangeSplitPointsExecNode {
                sample,
                resample,
                options,
            }) => Ok(Arc::new(RangeSplitPointsExec::try_new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &sample)?,
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &resample)?,
                decode_range_sample_options(options)?,
            )?)),
            NodeKind::RangeResample(r#gen::RangeResampleExecNode { input, decisions }) => {
                Ok(Arc::new(RangeResampleExec::try_new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    try_decode_physical_plan_with_converter(
                        ctx,
                        self,
                        proto_converter,
                        &decisions,
                    )?,
                )?))
            }
            NodeKind::RangeResampleDecision(r#gen::RangeResampleDecisionExecNode {
                sample,
                options,
            }) => Ok(Arc::new(RangeResampleDecisionExec::try_new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &sample)?,
                decode_range_sample_options(options)?,
            )?)),
            NodeKind::RangeChannel(r#gen::RangeChannelExecNode {
                input,
                split_points,
                ordering,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let split_points = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &split_points,
                )?;
                let ordering = ordering.ok_or_else(|| {
                    plan_datafusion_err!("RangeChannelExec is missing its ordering")
                })?;
                let ordering = self.try_decode_lex_ordering(
                    &ordering,
                    input.schema().as_ref(),
                    ctx,
                    proto_converter,
                )?;
                Ok(Arc::new(RangeChannelExec::try_new(
                    input,
                    split_points,
                    ordering,
                )?))
            }
            NodeKind::SeededRandom(r#gen::SeededRandomExecNode {
                input,
                columns,
                schema,
            }) => {
                let schema = try_decode_schema(&schema)?;
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let input_schema = input.schema();
                let columns = columns
                    .into_iter()
                    .map(|column| {
                        let r#gen::SeededRandomColumn { name, expr, seed } = column;
                        Ok(SeededRandomExprColumn {
                            name,
                            expr: try_decode_physical_expr_with_converter(
                                ctx,
                                self,
                                proto_converter,
                                &expr,
                                &input_schema,
                            )?,
                            seed: self.try_decode_partition_seed(seed)?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(SeededRandomExec::try_new(
                    input,
                    columns,
                    Arc::new(schema),
                )?))
            }
            NodeKind::Coalesce(r#gen::CoalesceExecNode {
                input,
                output_partitions,
            }) => Ok(Arc::new(CoalesceExec::new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                usize::try_from(output_partitions).map_err(|e| plan_datafusion_err!("{e}"))?,
            ))),
            NodeKind::DeletionVectorRowsWriter(r#gen::DeletionVectorRowsWriterExecNode {
                input,
                adds_input,
                table_url,
                path_column,
                row_index_column,
                version,
                operation_json,
                partition_value_columns_json,
                operation_mode,
                random_prefix_length,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let adds_input = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &adds_input,
                )?;
                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
                let operation = if let Some(s) = operation_json.as_ref() {
                    Some(
                        serde_json::from_str::<DeltaOperation>(s)
                            .map_err(|e| plan_datafusion_err!("{e}"))?,
                    )
                } else {
                    None
                };
                let partition_value_columns = partition_value_columns_json
                    .as_deref()
                    .map(serde_json::from_str::<Vec<PhysicalPartitionColumn>>)
                    .transpose()
                    .map_err(|e| plan_datafusion_err!("{e}"))?;
                let operation_mode =
                    Self::try_decode_deletion_vector_row_operation_mode(operation_mode)?;
                Ok(Arc::new(DeletionVectorRowsWriterExec::new(
                    input,
                    adds_input,
                    table_url,
                    DeletionVectorRowsWriterConfig::new(
                        path_column,
                        row_index_column,
                        operation_mode,
                        version,
                        random_prefix_length,
                        partition_value_columns,
                        operation,
                    ),
                )?))
            }
            NodeKind::IcebergWriter(r#gen::IcebergWriterExecNode {
                input,
                table_url,
                partition_columns,
                sink_mode,
                table_exists,
                options,
                lakehouse_table_json,
                row_level_mode,
                write_context_json,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let sink_mode = match sink_mode {
                    Some(mode) => mode,
                    None => return plan_err!("Missing sink_mode for IcebergWriterExec"),
                };
                let sink_mode = self.try_decode_physical_sink_mode(&sink_mode)?;
                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
                let partition_columns = partition_columns
                    .into_iter()
                    .map(|field| self.try_decode_catalog_partition_field(&field))
                    .collect::<Result<Vec<_>>>()?;
                let mut options = if options.is_empty() {
                    IcebergWriterExecOptions::default()
                } else {
                    serde_json::from_str(&options).map_err(|e| {
                        plan_datafusion_err!("failed to decode Iceberg options: {e}")
                    })?
                };
                if let Some(lakehouse_table) =
                    self.try_decode_lakehouse_table(&lakehouse_table_json)?
                {
                    options.lakehouse_table = Some(lakehouse_table);
                }
                if write_context_json.is_empty() {
                    return plan_err!("Missing write_context for IcebergWriterExec");
                }
                let write_context: IcebergWriteContext = serde_json::from_str(&write_context_json)
                    .map_err(|error| {
                        plan_datafusion_err!("failed to decode Iceberg write context: {error}")
                    })?;

                let mode = row_level_mode
                    .map(r#gen::IcebergRowLevelWriteMode::try_from)
                    .transpose()
                    .map_err(|error| {
                        plan_datafusion_err!("Invalid Iceberg row-level write mode: {error}")
                    })?;
                let writer = if mode == Some(r#gen::IcebergRowLevelWriteMode::CopyOnWrite) {
                    if !table_exists || !matches!(sink_mode, PhysicalSinkMode::Append) {
                        return plan_err!(
                            "Iceberg COW writer requires an existing table and append sink mode"
                        );
                    }
                    IcebergWriterExec::new_copy_on_write(
                        input,
                        table_url,
                        partition_columns,
                        options,
                        write_context,
                    )?
                } else if mode == Some(r#gen::IcebergRowLevelWriteMode::MergeOnRead) {
                    IcebergWriterExec::new_merge(
                        input,
                        table_url,
                        partition_columns,
                        sink_mode,
                        table_exists,
                        options,
                        write_context,
                    )?
                } else {
                    IcebergWriterExec::new(
                        input,
                        table_url,
                        partition_columns,
                        sink_mode,
                        table_exists,
                        options,
                        write_context,
                    )?
                };
                Ok(Arc::new(writer))
            }
            NodeKind::IcebergCommit(r#gen::IcebergCommitExecNode {
                input,
                table_url,
                lakehouse_table_json,
                table_replacement_json,
                validate_read_snapshot,
                expected_snapshot_id,
                snapshot_update_kind,
                dynamic_partition_overwrite,
                removed_data_file_paths,
                referenced_data_file_paths,
                output,
                overwrite_filter,
                row_level_conflict_json,
                target_branch,
                stage_only,
                create_branch_if_missing,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
                let lakehouse_table = self.try_decode_lakehouse_table(&lakehouse_table_json)?;
                let snapshot_update_kind =
                    Self::try_decode_iceberg_snapshot_update_kind(snapshot_update_kind)?;
                let overwrite_filter = overwrite_filter
                    .map(|filter| {
                        sail_iceberg::operations::conflict::OverwriteFilter::from_json(
                            &filter.predicate_json,
                        )
                    })
                    .transpose()?;
                let commit_target = if stage_only {
                    sail_iceberg::wap::SnapshotCommitTarget::StageOnly
                } else if let Some(branch) = target_branch {
                    sail_iceberg::wap::SnapshotCommitTarget::Branch {
                        name: branch,
                        create_if_missing: create_branch_if_missing,
                    }
                } else {
                    sail_iceberg::wap::SnapshotCommitTarget::default()
                };

                let row_level_conflict = row_level_conflict_json
                    .map(|json| {
                        serde_json::from_str(&json).map_err(|error| {
                            plan_datafusion_err!("invalid Iceberg row-level conflict: {error}")
                        })
                    })
                    .transpose()?;
                let commit =
                    IcebergCommitExec::new(input, table_url, lakehouse_table, snapshot_update_kind)
                        .with_commit_target(commit_target)
                        .with_expected_snapshot_id(
                            validate_read_snapshot.then_some(expected_snapshot_id),
                        )
                        .with_dynamic_partition_overwrite(dynamic_partition_overwrite)
                        .with_overwrite_filter(overwrite_filter)
                        .with_row_level_conflict(row_level_conflict)
                        .with_removed_data_file_paths(removed_data_file_paths)
                        .with_referenced_data_file_paths(referenced_data_file_paths)
                        .with_table_replacement(
                            table_replacement_json
                                .map(|json| {
                                    serde_json::from_str(&json).map_err(|error| {
                                        plan_datafusion_err!("invalid Iceberg replacement: {error}")
                                    })
                                })
                                .transpose()?,
                        );
                use r#gen::iceberg_commit_exec_node::Output;
                let commit = match output {
                    Some(Output::CommandOutput(output)) => {
                        let output = Self::try_decode_command_output(output)?;
                        if !matches!(output, CommandOutput::Empty | CommandOutput::Count) {
                            return plan_err!("unsupported Iceberg command output");
                        }
                        commit.with_output(output)
                    }
                    Some(Output::RewriteDataFilesOutput(output)) => commit
                        .with_rewrite_data_files_output(
                            Arc::new(try_decode_schema(&output.schema)?),
                            output.rewritten_data_files_count,
                            output.rewritten_bytes_count,
                            output.starting_sequence_number,
                        ),
                    None => return plan_err!("Missing output for IcebergCommitExec"),
                };
                Ok(Arc::new(commit))
            }
            NodeKind::IcebergManifestScan(r#gen::IcebergManifestScanExecNode {
                table_url,
                snapshot_json,
                pruning_json,
            }) => {
                let snapshot: sail_iceberg::spec::Snapshot = serde_json::from_str(&snapshot_json)
                    .map_err(|e| {
                    plan_datafusion_err!("failed to decode Iceberg snapshot: {e}")
                })?;
                let pruning = serde_json::from_str(&pruning_json).map_err(|error| {
                    plan_datafusion_err!("failed to decode Iceberg pruning: {error}")
                })?;
                Ok(Arc::new(IcebergManifestScanExec::new(
                    table_url, snapshot, pruning,
                )))
            }
            NodeKind::IcebergDiscovery(r#gen::IcebergDiscoveryExecNode {
                input,
                table_url,
                snapshot_id,
                input_partition_scan,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(IcebergDiscoveryExec::new(
                    input,
                    table_url,
                    snapshot_id,
                    input_partition_scan,
                )?))
            }
            NodeKind::IcebergScanByDataFiles(r#gen::IcebergScanByDataFilesExecNode {
                input,
                table_url,
                file_schema,
                projection,
                has_projection,
                predicate,
                limit,
                input_file_projection,
                preserve_file_groups,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let file_schema = Arc::new(try_decode_schema(&file_schema)?);
                let projection = has_projection
                    .then(|| {
                        projection
                            .into_iter()
                            .map(|index| {
                                usize::try_from(index).map_err(|error| {
                                    plan_datafusion_err!("invalid Iceberg projection: {error}")
                                })
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .transpose()?;
                let predicate = predicate
                    .map(|predicate| {
                        try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &predicate,
                            &file_schema,
                        )
                    })
                    .transpose()?;
                let limit = limit
                    .map(usize::try_from)
                    .transpose()
                    .map_err(|error| plan_datafusion_err!("invalid Iceberg limit: {error}"))?;
                let scan = IcebergScanByDataFilesExec::new(
                    input,
                    table_url,
                    file_schema,
                    projection,
                    predicate,
                    limit,
                )?;
                let input_file_projection = self.try_decode_physical_projection_exprs(
                    &input_file_projection,
                    scan.scan_output_schema(),
                    ctx,
                    proto_converter,
                )?;
                let scan = scan.with_input_file_projection(input_file_projection)?;
                Ok(Arc::new(if preserve_file_groups {
                    scan.preserve_file_groups()
                } else {
                    scan
                }))
            }
            NodeKind::IcebergFileTasks(r#gen::IcebergFileTasksExecNode { groups }) => Ok(Arc::new(
                IcebergFileTasksExec::try_from_serialized(&groups)?,
            )),
            NodeKind::DeltaOptimizeRewrite(r#gen::DeltaOptimizeRewriteExecNode {
                input,
                assignments,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let assignments = assignments
                    .into_iter()
                    .map(|assignment| {
                        assignment
                            .groups
                            .into_iter()
                            .map(|group| {
                                usize::try_from(group).map_err(|error| {
                                    plan_datafusion_err!(
                                        "Invalid Delta OPTIMIZE rewrite group: {error}"
                                    )
                                })
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(
                    sail_delta_lake::physical_plan::DeltaOptimizeRewriteExec::try_new(
                        input,
                        assignments,
                    )?,
                ))
            }
            NodeKind::IcebergRewrite(r#gen::IcebergRewriteExecNode {
                input,
                assignments,
                partial_progress,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let assignments = assignments
                    .into_iter()
                    .map(|assignment| {
                        assignment
                            .groups
                            .into_iter()
                            .map(|group| {
                                usize::try_from(group).map_err(|error| {
                                    plan_datafusion_err!("Invalid Iceberg rewrite group: {error}")
                                })
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(IcebergRewriteExec::try_new_with_progress(
                    input,
                    assignments,
                    partial_progress,
                )?))
            }
            NodeKind::IcebergMetadataRelation(r#gen::IcebergMetadataRelationExecNode {
                schema,
                scan,
            }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                Ok(Arc::new(IcebergMetadataRelationExec::try_from_serialized(
                    schema, &scan,
                )?))
            }
            NodeKind::UnsupportedIcebergRowScanSchema(schema) => Ok(Arc::new(
                UnsupportedIcebergRowScanExec::new(Arc::new(try_decode_schema(&schema)?)),
            )),
            NodeKind::IcebergMetadataScan(r#gen::IcebergMetadataScanExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(IcebergMetadataScanExec::new(input)))
            }
            NodeKind::IcebergStatistics(r#gen::IcebergStatisticsExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(IcebergStatisticsExec::new(input, Vec::new())))
            }
            NodeKind::IcebergDeleteApply(r#gen::IcebergDeleteApplyExecNode {
                input,
                data_file_path,
                positional_deletes_json,
                equality_deletes_json,
                table_url,
                iceberg_schema_json,
                input_file_projection,
                include_positional_deletes_json,
                include_equality_deletes_json,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let positional_deletes: Vec<sail_iceberg::spec::delete_index::PositionDeleteFile> =
                    serde_json::from_str(&positional_deletes_json).map_err(|e| {
                        plan_datafusion_err!("failed to decode positional delete descriptors: {e}")
                    })?;
                let equality_deletes: Vec<sail_iceberg::spec::delete_index::EqualityDeleteFile> =
                    serde_json::from_str(&equality_deletes_json).map_err(|e| {
                        plan_datafusion_err!("failed to decode equality delete descriptors: {e}")
                    })?;
                let include_positional_deletes: Vec<
                    sail_iceberg::spec::delete_index::PositionDeleteFile,
                > = if include_positional_deletes_json.is_empty() {
                    Vec::new()
                } else {
                    serde_json::from_str(&include_positional_deletes_json).map_err(|e| {
                        plan_datafusion_err!(
                            "failed to decode include positional delete descriptors: {e}"
                        )
                    })?
                };
                let include_equality_deletes: Vec<
                    sail_iceberg::spec::delete_index::EqualityDeleteFile,
                > = if include_equality_deletes_json.is_empty() {
                    Vec::new()
                } else {
                    serde_json::from_str(&include_equality_deletes_json).map_err(|e| {
                        plan_datafusion_err!(
                            "failed to decode include equality delete descriptors: {e}"
                        )
                    })?
                };
                let iceberg_schema: sail_iceberg::spec::Schema =
                    serde_json::from_str(&iceberg_schema_json).map_err(|e| {
                        plan_datafusion_err!("failed to decode Iceberg schema: {e}")
                    })?;
                let input_file_projection = self.try_decode_physical_projection_exprs(
                    &input_file_projection,
                    input.schema().as_ref(),
                    ctx,
                    proto_converter,
                )?;
                Ok(Arc::new(
                    IcebergDeleteApplyExec::new(
                        input,
                        data_file_path,
                        positional_deletes,
                        equality_deletes,
                        table_url,
                        iceberg_schema,
                    )
                    .with_include_deletes(include_positional_deletes, include_equality_deletes)
                    .with_input_file_projection(input_file_projection)?,
                ))
            }
            NodeKind::IcebergMergeMetadata(r#gen::IcebergMergeMetadataExecNode {
                input,
                data_file_path,
                file_column_name,
                row_index_column_name,
                data_file_partition_spec_id,
                data_file_metadata_json,
                row_lineage,
                file_lineage,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let merge_metadata = if data_file_path.is_empty() {
                    IcebergMergeMetadataExec::try_new_partitioned_files(
                        input,
                        file_column_name.ok_or_else(|| {
                            plan_datafusion_err!(
                                "partitioned Iceberg merge metadata plan is missing file column"
                            )
                        })?,
                        row_index_column_name,
                        file_lineage
                            .into_iter()
                            .map(|(path, lineage)| {
                                (
                                    path,
                                    sail_iceberg::physical_plan::RowLineage {
                                        first_row_id: lineage.first_row_id,
                                        data_sequence_number: lineage.data_sequence_number,
                                    },
                                )
                            })
                            .collect(),
                    )?
                } else {
                    IcebergMergeMetadataExec::try_new(
                        input,
                        data_file_path,
                        data_file_partition_spec_id.ok_or_else(|| {
                            plan_datafusion_err!(
                                "Iceberg merge metadata plan is missing partition spec id"
                            )
                        })?,
                        data_file_metadata_json.ok_or_else(|| {
                            plan_datafusion_err!(
                                "Iceberg merge metadata plan is missing partition values"
                            )
                        })?,
                        file_column_name,
                        row_index_column_name,
                        row_lineage.map(|lineage| sail_iceberg::physical_plan::RowLineage {
                            first_row_id: lineage.first_row_id,
                            data_sequence_number: lineage.data_sequence_number,
                        }),
                    )?
                };
                Ok(Arc::new(merge_metadata))
            }
            NodeKind::IcebergEqualityDeleteWriter(r#gen::IcebergEqualityDeleteWriterExecNode {
                input,
                table_url,
                table_properties_json,
                write_data_path,
                write_folder_storage_path,
                lakehouse_table_json,
                write_context_json,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let table_url = Url::parse(&table_url)
                    .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
                let table_properties =
                    self.try_decode_json(&table_properties_json, "Iceberg table properties")?;
                let lakehouse_table = self.try_decode_lakehouse_table(&lakehouse_table_json)?;
                if write_context_json.is_empty() {
                    return plan_err!("Missing write_context for IcebergEqualityDeleteWriterExec");
                }
                let write_context: IcebergWriteContext = serde_json::from_str(&write_context_json)
                    .map_err(|error| {
                        plan_datafusion_err!("failed to decode Iceberg write context: {error}")
                    })?;
                Ok(Arc::new(IcebergEqualityDeleteWriterExec::new(
                    input,
                    table_url,
                    table_properties,
                    write_data_path,
                    write_folder_storage_path,
                    write_context,
                    lakehouse_table,
                )?))
            }
            NodeKind::PythonDataSource(r#gen::PythonDataSourceExecNode {
                pickled_reader,
                schema,
                partitions,
            }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let partitions = partitions
                    .into_iter()
                    .map(|p| InputPartition {
                        partition_id: p.partition_id as usize,
                        data: p.data,
                    })
                    .collect();
                // Note: executor is created lazily in execute() on the worker
                Ok(Arc::new(PythonDataSourceExec::new(
                    pickled_reader,
                    schema,
                    partitions,
                )))
            }
            NodeKind::PythonDataSourceWrite(r#gen::PythonDataSourceWriteExecNode {
                pickled_writer,
                schema,
                is_arrow,
                input,
            }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                if schema.as_ref() != input.schema().as_ref() {
                    return plan_err!(
                        "PythonDataSourceWriteExec schema mismatch: encoded schema does not match input schema"
                    );
                }
                Ok(Arc::new(PythonDataSourceWriteExec::new(
                    input,
                    pickled_writer,
                    is_arrow,
                )))
            }
            NodeKind::PythonDataSourceWriteCommit(r#gen::PythonDataSourceWriteCommitExecNode {
                pickled_writer,
                expected_partitions,
                input,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(PythonDataSourceWriteCommitExec::new(
                    input,
                    pickled_writer,
                    expected_partitions as usize,
                )))
            }
            NodeKind::CatalogCommand(r#gen::CatalogCommandExecNode { schema, command }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let command: sail_catalog::command::CatalogCommand = serde_json::from_str(&command)
                    .map_err(|e| plan_datafusion_err!("failed to decode CatalogCommand: {e}"))?;
                Ok(Arc::new(CatalogCommandExec::new(command, schema)))
            }
            NodeKind::LakeProcedure(r#gen::LakeProcedureExecNode {
                schema,
                call,
                input,
                root_placement,
            }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let call: sail_common_datafusion::lakeprocedure::LakeProcedureCall =
                    serde_json::from_str(&call).map_err(|e| {
                        plan_datafusion_err!("failed to decode LakeProcedureCall: {e}")
                    })?;
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let root_placement = match root_placement {
                    0 => LakeProcedureRootPlacement::Coordinator,
                    1 => LakeProcedureRootPlacement::Distributed,
                    value => {
                        return plan_err!("invalid lake procedure root placement: {value}");
                    }
                };
                sail_iceberg::physical_plan::validate_iceberg_procedure_call_identity(
                    &input, &call,
                )?;
                let mut pending = vec![&input];
                while let Some(node) = pending.pop() {
                    if let Some(exec) =
                        node.downcast_ref::<sail_delta_lake::physical_plan::DeltaMaintenanceExec>()
                        && exec.call() != &call
                    {
                        return plan_err!(
                            "Delta maintenance call does not match its procedure boundary"
                        );
                    }
                    pending.extend(node.children());
                }
                let procedure = LakeProcedureExec::try_new(call, input, root_placement)?;
                if procedure.schema_ref().as_ref() != schema.as_ref() {
                    return plan_err!(
                        "decoded lake procedure schema does not match its descriptor"
                    );
                }
                Ok(Arc::new(procedure))
            }
            NodeKind::DeltaMaintenance(r#gen::DeltaMaintenanceExecNode {
                call,
                options,
                predicate,
                predicate_schema,
                input,
                optimize_plan,
            }) => {
                let call = serde_json::from_str(&call).map_err(|e| {
                    plan_datafusion_err!("failed to decode Delta maintenance call: {e}")
                })?;
                let predicate = match (predicate, predicate_schema) {
                    (None, None) => None,
                    (Some(predicate), Some(schema)) => {
                        let schema = Arc::new(try_decode_schema(&schema)?);
                        let expr = try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &predicate,
                            &schema,
                        )?;
                        Some(sail_delta_lake::physical_plan::DeltaMaintenancePredicate {
                            schema,
                            expr,
                        })
                    }
                    _ => return plan_err!("Delta maintenance predicate is missing its schema"),
                };
                let mut exec = sail_delta_lake::physical_plan::DeltaMaintenanceExec::try_new(
                    call,
                    options.into_iter().collect(),
                    predicate,
                )?;
                match (input.is_empty(), optimize_plan.is_empty()) {
                    (true, true) => {}
                    (false, false) => {
                        let input = try_decode_physical_plan_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &input,
                        )?;
                        let plan = serde_json::from_str(&optimize_plan).map_err(|e| {
                            plan_datafusion_err!("failed to decode Delta OPTIMIZE plan: {e}")
                        })?;
                        exec = exec.with_optimize(input, plan)?;
                    }
                    _ => return plan_err!("Delta OPTIMIZE input and plan must appear together"),
                }
                Ok(Arc::new(exec))
            }
            NodeKind::IcebergProcedure(r#gen::IcebergProcedureExecNode {
                call,
                planned_table,
                input,
                rewrite_data_files,
                predicate,
                table_stats,
            }) => {
                let call: sail_common_datafusion::lakeprocedure::LakeProcedureCall =
                    serde_json::from_str(&call).map_err(|e| {
                        plan_datafusion_err!("failed to decode Iceberg LakeProcedureCall: {e}")
                    })?;
                let input = if input.is_empty() {
                    None
                } else {
                    Some(try_decode_physical_plan_with_converter(
                        ctx,
                        self,
                        proto_converter,
                        &input,
                    )?)
                };
                let procedure = IcebergProcedureExec::try_new_from_serialized(
                    call,
                    &planned_table,
                    &rewrite_data_files,
                    &table_stats,
                    &predicate,
                    input,
                )?;
                procedure.validate()?;
                Ok(Arc::new(procedure))
            }
            NodeKind::IcebergTableStats(r#gen::IcebergTableStatsExecNode { input, columns }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(IcebergTableStatsExec::try_new_from_serialized(
                    input, &columns,
                )?))
            }
            NodeKind::Barrier(r#gen::BarrierExecNode {
                preconditions,
                plan,
            }) => {
                let preconditions = preconditions
                    .into_iter()
                    .map(|i| {
                        try_decode_physical_plan_with_converter(ctx, self, proto_converter, &i)
                    })
                    .collect::<Result<_>>()?;
                let plan =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &plan)?;
                Ok(Arc::new(BarrierExec::new(preconditions, plan)))
            }
            NodeKind::InputFileMetadata(r#gen::InputFileMetadataExecNode { projection_plan }) => {
                let projection_plan = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &projection_plan,
                )?;
                let projection = projection_plan
                    .downcast_ref::<ProjectionExec>()
                    .ok_or_else(|| {
                        plan_datafusion_err!(
                            "InputFileMetadataExecNode payload is not a ProjectionExec"
                        )
                    })?;
                let scan = projection
                    .input()
                    .downcast_ref::<DataSourceExec>()
                    .ok_or_else(|| {
                        plan_datafusion_err!(
                            "InputFileMetadataExecNode projection input is not a DataSourceExec"
                        )
                    })?;
                let config = scan
                    .data_source()
                    .downcast_ref::<FileScanConfig>()
                    .ok_or_else(|| {
                        plan_datafusion_err!("InputFileMetadataExecNode input is not a file scan")
                    })?;
                let source = Arc::new(InputFileMetadataSource::try_new_with_projection(
                    Arc::clone(&config.file_source),
                    projection.projection_expr().clone(),
                )?) as Arc<dyn FileSource>;
                let statistics = Statistics::new_unknown(source.table_schema().table_schema());
                let mut config = FileScanConfigBuilder::from(config.clone())
                    .with_source(source)
                    .with_statistics(statistics)
                    .with_output_ordering(Vec::new())
                    .with_output_partitioning(None)
                    .build();
                config.constraints = Constraints::default();
                Ok(Arc::new(DataSourceExec::new(Arc::new(config))))
            }
            _ => plan_err!("unsupported physical plan node: {node_kind:?}"),
        }
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let node_kind = if let Some(range) = node.downcast_ref::<RangeExec>() {
            let schema = try_encode_schema(range.original_schema().as_ref())?;
            let projection = self.try_encode_projection(range.projection())?;
            NodeKind::Range(r#gen::RangeExecNode {
                start: range.range().start,
                end: range.range().end,
                step: range.range().step,
                num_partitions: range.num_partitions() as u64,
                schema,
                projection,
            })
        } else if let Some(show_string) = node.downcast_ref::<ShowStringExec>() {
            let schema = try_encode_schema(show_string.schema().as_ref())?;
            NodeKind::ShowString(r#gen::ShowStringExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    show_string.input().clone(),
                )?,
                names: show_string.names().to_vec(),
                limit: show_string.limit() as u64,
                style: self.try_encode_show_string_style(show_string.format().style())?,
                truncate: show_string.format().truncate() as u64,
                schema,
                timezone: show_string.format().timezone().map(|x| x.to_string()),
            })
        } else if let Some(stage_input) = node.downcast_ref::<StageInputExec<usize>>() {
            let eq_properties = self.try_encode_equivalence_properties(
                stage_input.properties().equivalence_properties(),
                proto_converter,
            )?;
            let partitioning = stage_input.properties().output_partitioning();
            let partitioning = match partitioning {
                Partitioning::Hash(exprs, count) if exprs.iter().any(uses_stage_scalar) => self
                    .try_encode_partitioning(
                        &Partitioning::UnknownPartitioning(*count),
                        proto_converter,
                    )?,
                _ => self.try_encode_partitioning(partitioning, proto_converter)?,
            };
            let bounded = match stage_input.properties().boundedness {
                Boundedness::Bounded => true,
                Boundedness::Unbounded {
                    requires_infinite_memory: _,
                } => false,
            };
            NodeKind::StageInput(r#gen::StageInputExecNode {
                input: *stage_input.input() as u64,
                eq_properties: Some(eq_properties),
                partitioning,
                bounded,
            })
        } else if let Some(system_table) = node.downcast_ref::<SystemTableExec>() {
            let table = serde_json::to_string(&system_table.table())
                .map_err(|e| plan_datafusion_err!("{e}"))?;
            let projection = system_table
                .projection()
                .map(|x| r#gen::PhysicalProjection {
                    columns: x.iter().map(|c| *c as u64).collect(),
                });
            let filters = system_table
                .filters()
                .iter()
                .map(|expr| try_encode_physical_expr_with_converter(self, proto_converter, expr))
                .collect::<Result<_>>()?;
            let fetch = system_table.fetch().map(|f| f as u64);
            NodeKind::SystemTable(r#gen::SystemTableExecNode {
                table,
                projection,
                filters,
                fetch,
            })
        } else if let Some(tail) = node.downcast_ref::<TailExec>() {
            NodeKind::Tail(r#gen::TailExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    tail.input().clone(),
                )?,
                fetch: tail.fetch() as u64,
            })
        } else if let Some(schema_pivot) = node.downcast_ref::<SchemaPivotExec>() {
            let schema = try_encode_schema(schema_pivot.schema().as_ref())?;
            NodeKind::SchemaPivot(r#gen::SchemaPivotExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    schema_pivot.input().clone(),
                )?,
                names: schema_pivot.names().to_vec(),
                schema,
            })
        } else if let Some(map_partitions) = node.downcast_ref::<MapPartitionsExec>() {
            let udf = self.try_encode_stream_udf(map_partitions.udf().as_ref())?;
            let schema = try_encode_schema(map_partitions.schema().as_ref())?;
            NodeKind::MapPartitions(r#gen::MapPartitionsExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    map_partitions.input().clone(),
                )?,
                udf: Some(udf),
                schema,
            })
        } else if let Some(checkpoint) = node.downcast_ref::<RemoteCheckpointWriteExec>() {
            NodeKind::RemoteCheckpointWrite(r#gen::RemoteCheckpointWriteExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    checkpoint.input().clone(),
                )?,
                object_store_url: checkpoint.object_store_url().as_str().to_string(),
                prefix: checkpoint.prefix().to_string(),
                storage_schema: try_encode_schema(checkpoint.storage_schema().as_ref())?,
                input_ordering: checkpoint
                    .input_ordering()
                    .map(|ordering| self.try_encode_lex_ordering(ordering, proto_converter))
                    .transpose()?,
            })
        } else if let Some(checkpoint) = node.downcast_ref::<RemoteCheckpointCommitExec>() {
            NodeKind::RemoteCheckpointCommit(r#gen::RemoteCheckpointCommitExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    checkpoint.input().clone(),
                )?,
                relation_id: checkpoint.relation_id().to_string(),
                object_store_url: checkpoint.object_store_url().as_str().to_string(),
                prefix: checkpoint.prefix().to_string(),
                logical_schema: try_encode_schema(checkpoint.logical_schema().as_ref())?,
                storage_schema: try_encode_schema(checkpoint.storage_schema().as_ref())?,
                output_partitioning: self.try_encode_partitioning(
                    checkpoint.checkpoint_partitioning(),
                    proto_converter,
                )?,
                output_ordering: checkpoint
                    .checkpoint_ordering()
                    .map(|ordering| self.try_encode_lex_ordering(ordering, proto_converter))
                    .transpose()?,
            })
        } else if let Some(work_table) = node.downcast_ref::<WorkTableExec>() {
            let name = work_table.name().to_string();
            let schema = try_encode_schema(work_table.schema().as_ref())?;
            NodeKind::WorkTable(r#gen::WorkTableExecNode { name, schema })
        } else if let Some(recursive_query) = node.downcast_ref::<RecursiveQueryExec>() {
            let name = recursive_query.name().to_string();
            let static_term = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                recursive_query.static_term().clone(),
            )?;
            let recursive_term = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                recursive_query.recursive_term().clone(),
            )?;
            let is_distinct = recursive_query.is_distinct();
            let output_schema = try_encode_schema(recursive_query.schema().as_ref())?;
            NodeKind::RecursiveQuery(r#gen::RecursiveQueryExecNode {
                name,
                static_term,
                recursive_term,
                is_distinct,
                output_schema,
            })
        } else if let Some(sort_merge_join) = node.downcast_ref::<SortMergeJoinExec>() {
            let left = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                sort_merge_join.left().clone(),
            )?;
            let right = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                sort_merge_join.right().clone(),
            )?;
            let on: Vec<r#gen::JoinOn> = sort_merge_join
                .on()
                .iter()
                .map(|(left, right)| {
                    let left =
                        try_encode_physical_expr_with_converter(self, proto_converter, left)?;
                    let right =
                        try_encode_physical_expr_with_converter(self, proto_converter, right)?;
                    Ok(r#gen::JoinOn { left, right })
                })
                .collect::<Result<_>>()?;
            let filter = sort_merge_join
                .filter()
                .as_ref()
                .map(|join_filter| {
                    let expression = try_encode_physical_expr_with_converter(
                        self,
                        proto_converter,
                        join_filter.expression(),
                    )?;
                    let column_indices = join_filter
                        .column_indices()
                        .iter()
                        .map(|i| {
                            let index = i.index as u32;
                            let side: gen_datafusion_common::JoinSide = i.side.into();
                            let side = side.as_str_name().to_string();
                            r#gen::ColumnIndex { index, side }
                        })
                        .collect();
                    let schema = try_encode_schema(join_filter.schema())?;
                    Ok(r#gen::JoinFilter {
                        expression,
                        column_indices,
                        schema,
                    })
                })
                .map_or(Ok(None), |v: Result<r#gen::JoinFilter>| v.map(Some))?;
            let join_type = ProtoJoinType::from(sort_merge_join.join_type());
            let join_type = join_type.as_str_name().to_string();
            let sort_options = sort_merge_join
                .sort_options()
                .iter()
                .map(|x| r#gen::SortOptions {
                    descending: x.descending,
                    nulls_first: x.nulls_first,
                })
                .collect();
            let null_equals_null = match sort_merge_join.null_equality() {
                datafusion::common::NullEquality::NullEqualsNull => true,
                datafusion::common::NullEquality::NullEqualsNothing => false,
            };
            NodeKind::SortMergeJoin(r#gen::SortMergeJoinExecNode {
                left,
                right,
                on,
                filter,
                join_type,
                sort_options,
                null_equals_null,
            })
        } else if let Some(partial_sort) = node.downcast_ref::<PartialSortExec>() {
            let expr = Some(self.try_encode_lex_ordering(partial_sort.expr(), proto_converter)?);
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                partial_sort.input().clone(),
            )?;
            let common_prefix_length = partial_sort.common_prefix_length() as u64;
            NodeKind::PartialSort(r#gen::PartialSortExecNode {
                expr,
                input,
                common_prefix_length,
            })
        } else if let Some(top_k) = node.downcast_ref::<PartitionedTopKExec>() {
            let expr = Some(self.try_encode_lex_ordering(top_k.expr(), proto_converter)?);
            let partition_prefix_len =
                u64::try_from(top_k.partition_prefix_len()).map_err(|_| {
                    plan_datafusion_err!(
                        "PartitionedTopKExec partition prefix length is too large: {}",
                        top_k.partition_prefix_len()
                    )
                })?;
            let fetch = u64::try_from(top_k.fetch()).map_err(|_| {
                plan_datafusion_err!("PartitionedTopKExec fetch is too large: {}", top_k.fetch())
            })?;
            NodeKind::PartitionedTopK(r#gen::PartitionedTopKExecNode {
                expr,
                partition_prefix_len,
                fetch,
                window_fn_kind: Self::try_encode_partitioned_top_k_window_fn_kind(top_k.fn_kind()),
                ranking_field: top_k
                    .ranking_field()
                    .map(try_encode_field_ref)
                    .transpose()?,
            })
        } else if let Some(data_source) = node.downcast_ref::<RemoteDataSourceExec>() {
            let data_source = data_source.data_source();
            let (source, output_partitioning) =
                if let Some(checkpoint) = data_source.downcast_ref::<CheckpointDataSource>() {
                    (
                        checkpoint.source(),
                        self.try_encode_partitioning(
                            checkpoint.checkpoint_partitioning(),
                            proto_converter,
                        )?,
                    )
                } else {
                    (data_source, Vec::new())
                };
            if let Some(file_scan) = source.downcast_ref::<FileScanConfig>() {
                let file_source = file_scan.file_source();
                if let Some(metadata_source) = file_source.downcast_ref::<InputFileMetadataSource>()
                {
                    let mut source_config = file_scan.clone();
                    source_config.file_source = Arc::clone(metadata_source.file_source());
                    let source_scan = DataSourceExec::new(Arc::new(source_config));
                    let remote_scan =
                        Arc::new(RemoteDataSourceExec::new(&source_scan)) as Arc<dyn ExecutionPlan>;
                    let projection = Arc::new(ProjectionExec::try_new(
                        metadata_source
                            .metadata_projection()
                            .as_ref()
                            .iter()
                            .cloned(),
                        remote_scan,
                    )?) as Arc<dyn ExecutionPlan>;
                    let projection_plan =
                        try_encode_physical_plan_with_converter(self, proto_converter, projection)?;
                    NodeKind::InputFileMetadata(r#gen::InputFileMetadataExecNode {
                        projection_plan,
                    })
                } else if let Some(text_source) = file_source.downcast_ref::<TextSource>() {
                    let base_config = try_encode_message(serialize_file_scan_config(
                        file_scan,
                        self,
                        proto_converter,
                    )?)?;
                    let file_compression_type =
                        self.try_encode_file_compression_type(file_scan.file_compression_type)?;
                    NodeKind::Text(r#gen::TextExecNode {
                        base_config,
                        file_compression_type,
                        whole_text: text_source.whole_text(),
                        line_sep: text_source.line_sep().map(|x| vec![x]),
                    })
                } else if file_source.is::<BinarySource>() {
                    let base_config = try_encode_message(serialize_file_scan_config(
                        file_scan,
                        self,
                        proto_converter,
                    )?)?;
                    NodeKind::BinarySource(r#gen::BinarySourceExecNode { base_config })
                } else if let Some(csv_source) = file_source.downcast_ref::<CsvSource>() {
                    let base_config = try_encode_message(serialize_file_scan_config(
                        file_scan,
                        self,
                        proto_converter,
                    )?)?;
                    let mut csv_options = csv_source.options().clone();
                    csv_options.compression = file_scan.file_compression_type.into();
                    let options = try_encode_message(gen_datafusion_common::CsvOptions::try_from(
                        &csv_options,
                    )?)?;
                    let eq_filters = csv_source
                        .eq_filters()
                        .iter()
                        .map(|(column_index, value)| r#gen::CsvEqFilter {
                            column_index: *column_index as u64,
                            value: value.clone(),
                        })
                        .collect();
                    NodeKind::Csv(r#gen::CsvExecNode {
                        base_config,
                        options,
                        eq_filters,
                        temporal_options: encode_file_temporal_options(
                            csv_source.temporal_options(),
                        ),
                    })
                } else if let Some(parquet_source) = file_source.downcast_ref::<ParquetSource>() {
                    // The Parquet node carries the adapter configuration separately.
                    let mut base_scan = file_scan.clone();
                    base_scan.expr_adapter_factory = None;
                    let base_config = try_encode_message(serialize_file_scan_config(
                        &base_scan,
                        self,
                        proto_converter,
                    )?)?;
                    let options = gen_datafusion_common::TableParquetOptions::try_from(
                        parquet_source.table_parquet_options(),
                    )?;
                    let options = try_encode_message(options)?;
                    let predicate = parquet_source
                        .filter()
                        .map(|predicate| {
                            try_encode_physical_expr_with_converter(
                                self,
                                proto_converter,
                                &predicate,
                            )
                        })
                        .transpose()?;
                    let (struct_field_matching, cast_mode) =
                        Self::parquet_schema_evolution_modes(file_scan)?;
                    // Only opt into remote caching without object validators when every
                    // file in the scan is explicitly marked protocol-immutable.
                    let has_files = file_scan.file_groups.iter().any(|group| !group.is_empty());
                    let immutable_files = has_files
                        && file_scan.file_groups.iter().all(|group| {
                            group.files().iter().all(|file| {
                                file.extensions
                                    .get::<sail_common_datafusion::scan::ImmutableParquetFile>()
                                    .is_some()
                            })
                        });
                    let has_validators = file_scan.file_groups.iter().any(|group| {
                        group.files().iter().any(|file| {
                            file.object_meta.e_tag.is_some() || file.object_meta.version.is_some()
                        })
                    });
                    let file_validators = if has_validators {
                        file_scan
                            .file_groups
                            .iter()
                            .map(|group| r#gen::FileGroupValidators {
                                files: group
                                    .files()
                                    .iter()
                                    .map(|file| r#gen::PartitionedFileValidator {
                                        e_tag: file.object_meta.e_tag.clone(),
                                        version: file.object_meta.version.clone(),
                                    })
                                    .collect(),
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                    NodeKind::Parquet(r#gen::ParquetExecNode {
                        base_config,
                        options,
                        predicate,
                        output_partitioning,
                        struct_field_matching: Self::try_encode_struct_field_matching(
                            struct_field_matching,
                        ),
                        cast_mode: Self::try_encode_schema_evolution_cast_mode(cast_mode),
                        virtual_columns: parquet_source
                            .table_schema()
                            .virtual_columns()
                            .iter()
                            .map(try_encode_field_ref)
                            .collect::<Result<Vec<_>>>()?,
                        file_validators,
                        immutable_files,
                    })
                } else if let Some(json_source) = file_source.downcast_ref::<SailJsonSource>() {
                    let base_config = try_encode_message(serialize_file_scan_config(
                        file_scan,
                        self,
                        proto_converter,
                    )?)?;
                    let file_compression_type =
                        self.try_encode_file_compression_type(file_scan.file_compression_type)?;
                    NodeKind::NdJson(r#gen::NdJsonExecNode {
                        base_config,
                        file_compression_type,
                        temporal_options: encode_file_temporal_options(
                            json_source.temporal_options(),
                        ),
                        newline_delimited: (!json_source.is_newline_delimited()).then_some(false),
                    })
                } else if file_source.is::<JsonSource>() {
                    let base_config = try_encode_message(serialize_file_scan_config(
                        file_scan,
                        self,
                        proto_converter,
                    )?)?;
                    let file_compression_type =
                        self.try_encode_file_compression_type(file_scan.file_compression_type)?;
                    NodeKind::NdJson(r#gen::NdJsonExecNode {
                        base_config,
                        file_compression_type,
                        temporal_options: None,
                        newline_delimited: None,
                    })
                } else if let Some(arrow_source) = file_source.downcast_ref::<ArrowSource>() {
                    let base_config = try_encode_message(serialize_file_scan_config(
                        file_scan,
                        self,
                        proto_converter,
                    )?)?;
                    let struct_field_matching =
                        Self::try_encode_struct_field_matching(arrow_source.field_matching());
                    NodeKind::Arrow(r#gen::ArrowExecNode {
                        base_config,
                        struct_field_matching,
                        stream: arrow_source.is_stream(),
                    })
                } else if file_source.is::<IcebergImportedFileSource>() {
                    // Reconstruct the field-ID adapter separately from the base file scan.
                    let mut base_scan = file_scan.clone();
                    let schema_evolution = base_scan.expr_adapter_factory.take().is_some();
                    let base_config = try_encode_message(serialize_file_scan_config(
                        &base_scan,
                        self,
                        proto_converter,
                    )?)?;
                    NodeKind::IcebergImported(r#gen::IcebergImportedExecNode {
                        base_config,
                        format: "avro".into(),
                        schema_evolution,
                    })
                } else if let Some(avro_source) = file_source.downcast_ref::<AvroSource>() {
                    let base_config = try_encode_message(serialize_file_scan_config(
                        file_scan,
                        self,
                        proto_converter,
                    )?)?;
                    let struct_field_matching =
                        Self::try_encode_struct_field_matching(avro_source.field_matching());
                    NodeKind::Avro(r#gen::AvroExecNode {
                        base_config,
                        struct_field_matching,
                    })
                } else {
                    return plan_err!("unsupported data source node: {data_source:?}");
                }
            } else if let Some(memory) = source.downcast_ref::<MemorySourceConfig>() {
                // `memory.schema()` is the schema after projection.
                // We must use the original schema here.
                let schema = memory.original_schema();
                let partitions = memory
                    .partitions()
                    .iter()
                    .map(|x| write_record_batches(x, schema.as_ref()))
                    .collect::<Result<_>>()?;
                let projection = memory
                    .projection()
                    .as_ref()
                    .map(|x| r#gen::PhysicalProjection {
                        columns: x.iter().map(|c| *c as u64).collect(),
                    });
                let schema = try_encode_schema(schema.as_ref())?;
                let sort_information =
                    self.try_encode_lex_orderings(memory.sort_information(), proto_converter)?;
                NodeKind::Memory(r#gen::MemoryExecNode {
                    partitions,
                    schema,
                    projection,
                    show_sizes: memory.show_sizes(),
                    sort_information,
                    limit: memory.fetch().map(|x| x as u64),
                    output_partitioning,
                })
            } else {
                return plan_err!("unsupported data source node: {data_source:?}");
            }
        } else if let Some(delta_writer_exec) = node.downcast_ref::<DeltaWriterExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                delta_writer_exec.input().clone(),
            )?;
            let sink_mode = self.try_encode_physical_sink_mode(delta_writer_exec.sink_mode())?;
            NodeKind::DeltaWriter(Box::new(r#gen::DeltaWriterExecNode {
                input,
                table_url: delta_writer_exec.table_url().to_string(),
                options: serde_json::to_string(delta_writer_exec.options())
                    .map_err(|e| plan_datafusion_err!("{e}"))?,
                sink_schema: try_encode_schema(delta_writer_exec.sink_schema())?,
                partition_columns: delta_writer_exec.partition_columns().to_vec(),
                table_exists: delta_writer_exec.table_exists(),
                sink_mode: Some(sink_mode),
                metadata_configuration: delta_writer_exec.metadata_configuration().clone(),
                write_context: Some(
                    self.try_encode_delta_write_context(delta_writer_exec.write_context())?,
                ),
            }))
        } else if let Some(delta_commit_exec) = node.downcast_ref::<DeltaCommitExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                delta_commit_exec.input().clone(),
            )?;
            let sink_mode = self.try_encode_physical_sink_mode(delta_commit_exec.sink_mode())?;
            let staged_create = delta_commit_exec.staged_create().map(|staged| {
                Box::new(r#gen::DeltaStagedCreate {
                    catalog_table: staged.catalog_table.clone(),
                    location: staged.location.clone(),
                    staging_table_id: staged.staging_table_id.clone(),
                    comment: staged.comment.clone(),
                    ignore_if_exists: staged.ignore_if_exists,
                    staging_context: staged.staging_context.clone(),
                })
            });
            let table_replacement_json = delta_commit_exec
                .table_replacement()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| {
                    plan_datafusion_err!("failed to encode DeltaCommitExec table_replacement: {e}")
                })?;
            NodeKind::DeltaCommit(r#gen::DeltaCommitExecNode {
                input,
                table_url: delta_commit_exec.table_url().to_string(),
                partition_columns: delta_commit_exec.partition_columns().to_vec(),
                table_exists: delta_commit_exec.table_exists(),
                output: Self::encode_command_output(delta_commit_exec.output()),
                sink_schema: try_encode_schema(delta_commit_exec.sink_schema())?,
                sink_mode: Some(sink_mode),
                user_metadata: delta_commit_exec.user_metadata().map(str::to_owned),
                commit_context: Some(
                    self.try_encode_delta_commit_context(delta_commit_exec.commit_context())?,
                ),
                lakehouse_table_json: self
                    .try_encode_lakehouse_table(delta_commit_exec.lakehouse_table())?,
                staged_create,
                table_replacement_json,
            })
        } else if let Some(delta_scan_by_adds_exec) = node.downcast_ref::<DeltaScanByAddsExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                delta_scan_by_adds_exec.input().clone(),
            )?;
            let table_schema = try_encode_schema(delta_scan_by_adds_exec.table_schema())?;
            let output_schema = try_encode_schema(delta_scan_by_adds_exec.scan_output_schema())?;
            let scan_config_json = serde_json::to_string(delta_scan_by_adds_exec.scan_config())
                .map_err(|e| plan_datafusion_err!("failed to encode Delta scan config: {e}"))?;
            let projection = delta_scan_by_adds_exec
                .projection()
                .map(|p| {
                    self.try_encode_projection(p)
                        .map(|columns| r#gen::PhysicalProjection { columns })
                })
                .transpose()
                .map_err(|_| plan_datafusion_err!("invalid projection for DeltaScanByAddsExec"))?;
            let limit = delta_scan_by_adds_exec
                .limit()
                .map(u64::try_from)
                .transpose()
                .map_err(|_| plan_datafusion_err!("invalid limit for DeltaScanByAddsExec"))?;
            let pushdown_filter = if let Some(pred) = delta_scan_by_adds_exec.pushdown_filter() {
                Some(try_encode_physical_expr_with_converter(
                    self,
                    proto_converter,
                    pred,
                )?)
            } else {
                None
            };
            let statistics =
                Some(self.try_encode_statistics(delta_scan_by_adds_exec.statistics())?);
            let input_file_projection = self.try_encode_physical_projection_exprs(
                delta_scan_by_adds_exec.input_file_projection(),
                proto_converter,
            )?;
            let catalog_managed_commits_json = delta_scan_by_adds_exec
                .catalog_managed_commits()
                .map(|value| self.try_encode_json(value, "Delta catalog-managed commit set"))
                .unwrap_or_else(|| Ok(String::new()))?;
            NodeKind::DeltaScanByAdds(r#gen::DeltaScanByAddsExecNode {
                input,
                table_url: delta_scan_by_adds_exec.table_url().to_string(),
                table_id: delta_scan_by_adds_exec.table_id().to_string(),
                table_schema,
                output_schema: Some(output_schema),
                scan_config_json,
                projection,
                limit,
                pushdown_filter,
                version: delta_scan_by_adds_exec.version(),
                preserve_file_groups: delta_scan_by_adds_exec.preserves_file_groups(),
                statistics,
                catalog_managed_commits_json,
                input_file_projection,
            })
        } else if let Some(delta_discovery_exec) = node.downcast_ref::<DeltaDiscoveryExec>() {
            let input = Some(try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                delta_discovery_exec.input(),
            )?);
            NodeKind::DeltaDiscovery(r#gen::DeltaDiscoveryExecNode {
                table_url: delta_discovery_exec.table_url().to_string(),
                version: delta_discovery_exec.version(),
                input,
                input_partition_columns: delta_discovery_exec.input_partition_columns().to_vec(),
                input_partition_scan: delta_discovery_exec.input_partition_scan(),
            })
        } else if let Some(delta_metadata_stats_exec) =
            node.downcast_ref::<DeltaMetadataStatsExec>()
        {
            NodeKind::DeltaMetadataStats(r#gen::DeltaMetadataStatsExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    delta_metadata_stats_exec.input().clone(),
                )?,
                stats_schema: try_encode_schema(delta_metadata_stats_exec.stats_schema())?,
            })
        } else if let Some(delta_remove_actions_exec) =
            node.downcast_ref::<DeltaRemoveActionsExec>()
        {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                delta_remove_actions_exec.children()[0].clone(),
            )?;
            let partition_value_columns_json = delta_remove_actions_exec
                .partition_value_columns()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| plan_datafusion_err!("{e}"))?;
            NodeKind::DeltaRemoveActions(r#gen::DeltaRemoveActionsExecNode {
                input,
                partition_value_columns_json,
            })
        } else if let Some(delta_log_replay_exec) = node.downcast_ref::<DeltaLogReplayExec>() {
            let children = delta_log_replay_exec.children();
            let replay_input = match (delta_log_replay_exec.mode(), children.as_slice()) {
                (DeltaLogReplayMode::Sort, [input]) => {
                    r#gen::delta_log_replay_exec_node::ReplayInput::SortInput(
                        try_encode_physical_plan_with_converter(
                            self,
                            proto_converter,
                            (*input).clone(),
                        )?,
                    )
                }
                (DeltaLogReplayMode::Hash, [checkpoint_input, commits_input]) => {
                    r#gen::delta_log_replay_exec_node::ReplayInput::HashInputs(
                        r#gen::DeltaLogReplayHashInputs {
                            checkpoint_input: try_encode_physical_plan_with_converter(
                                self,
                                proto_converter,
                                (*checkpoint_input).clone(),
                            )?,
                            commits_input: try_encode_physical_plan_with_converter(
                                self,
                                proto_converter,
                                (*commits_input).clone(),
                            )?,
                        },
                    )
                }
                (DeltaLogReplayMode::HashCommits, [commits]) => {
                    r#gen::delta_log_replay_exec_node::ReplayInput::HashCommitsInput(
                        try_encode_physical_plan_with_converter(
                            self,
                            proto_converter,
                            (*commits).clone(),
                        )?,
                    )
                }
                _ => {
                    return plan_err!("DeltaLogReplayExec children do not match its replay mode");
                }
            };
            NodeKind::DeltaLogReplay(r#gen::DeltaLogReplayExecNode {
                table_url: delta_log_replay_exec.table_url().to_string(),
                version: delta_log_replay_exec.version(),
                checkpoint_files: delta_log_replay_exec.checkpoint_files().to_vec(),
                commit_files: delta_log_replay_exec.commit_files().to_vec(),
                replay_input: Some(replay_input),
                legacy_int96_stats_paths: delta_log_replay_exec
                    .legacy_int96_stats_paths()
                    .iter()
                    .map(|segments| r#gen::delta_log_replay_exec_node::ColumnPath {
                        segments: segments.clone(),
                    })
                    .collect(),
            })
        } else if let Some(console_sink) = node.downcast_ref::<ConsoleSinkExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                console_sink.input().clone(),
            )?;
            NodeKind::ConsoleSink(r#gen::ConsoleSinkExecNode { input })
        } else if let Some(noop_sink) = node.downcast_ref::<NoopSinkExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                noop_sink.input().clone(),
            )?;
            NodeKind::NoopSink(r#gen::NoopSinkExecNode { input })
        } else if let Some(socket_source) = node.downcast_ref::<SocketSourceExec>() {
            let options = socket_source.options();
            let max_batch_size = u64::try_from(options.max_batch_size).map_err(|_| {
                plan_datafusion_err!("cannot encode max batch size for socket source")
            })?;
            let schema = try_encode_schema(socket_source.original_schema())?;
            let projection = self.try_encode_projection(socket_source.projection())?;
            NodeKind::SocketSource(r#gen::SocketSourceExecNode {
                host: options.host.clone(),
                port: options.port as u32,
                max_batch_size,
                timeout_sec: options.timeout_sec,
                schema,
                projection,
            })
        } else if let Some(rate_source) = node.downcast_ref::<RateSourceExec>() {
            let options = rate_source.options();
            let rows_per_second = u64::try_from(options.rows_per_second).map_err(|_| {
                plan_datafusion_err!("cannot encode rows per second for rate source")
            })?;
            let num_partitions = u64::try_from(options.num_partitions).map_err(|_| {
                plan_datafusion_err!("cannot encode number of partitions for rate source")
            })?;
            let schema = try_encode_schema(rate_source.original_schema())?;
            let projection = self.try_encode_projection(rate_source.projection())?;
            NodeKind::RateSource(r#gen::RateSourceExecNode {
                rows_per_second,
                num_partitions,
                schema,
                projection,
            })
        } else if let Some(data_sink) = node.downcast_ref::<DataSinkExec>() {
            let sort_order = match data_sink.sort_order() {
                Some(requirements) => {
                    let expr = requirements
                        .iter()
                        .map(|requirement| {
                            let expr: PhysicalSortExpr = requirement.to_owned().into();
                            let sort_expr = PhysicalSortExprNode {
                                expr: Some(Box::new(physical_expr_to_proto_with_converter(
                                    self,
                                    proto_converter,
                                    &expr.expr,
                                )?)),
                                asc: !expr.options.descending,
                                nulls_first: expr.options.nulls_first,
                            };
                            Ok(sort_expr)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Some(datafusion_proto::protobuf::PhysicalSortExprNodeCollection {
                        physical_sort_expr_nodes: expr,
                    })
                }
                None => None,
            };
            let sort_order = if let Some(sort_order) = sort_order {
                let physical_sort_expr_nodes = sort_order
                    .physical_sort_expr_nodes
                    .into_iter()
                    .map(try_encode_message)
                    .collect::<Result<_>>()?;
                Some(r#gen::PhysicalSortExprNodeCollection {
                    physical_sort_expr_nodes,
                })
            } else {
                None
            };
            if let Some(sink) = data_sink.sink().downcast_ref::<ArrowSink>() {
                NodeKind::ArrowSink(r#gen::ArrowSinkExecNode {
                    base_config: try_encode_message(
                        datafusion_proto::protobuf::FileSinkConfig::try_from(sink.config())?,
                    )?,
                    compression: sink.options().compression.to_string(),
                    compression_level: sink.options().compression_level,
                    alignment: u64::try_from(sink.options().alignment)
                        .map_err(|_| plan_datafusion_err!("invalid Arrow sink alignment"))?,
                    sort_order,
                })
            } else if let Some(sink) = data_sink.sink().downcast_ref::<AvroSink>() {
                NodeKind::AvroSink(r#gen::AvroSinkExecNode {
                    base_config: try_encode_message(
                        datafusion_proto::protobuf::FileSinkConfig::try_from(sink.config())?,
                    )?,
                    sort_order,
                })
            } else if let Some(sink) = data_sink.sink().downcast_ref::<SparkCsvSink>() {
                NodeKind::SparkCsvSink(r#gen::SparkCsvSinkExecNode {
                    sink: try_encode_message(datafusion_proto::protobuf::CsvSink::try_from(
                        sink.inner().as_ref(),
                    )?)?,
                    sort_order,
                    temporal_options: encode_file_temporal_options(sink.temporal_options()),
                })
            } else if let Some(sink) = data_sink.sink().downcast_ref::<SparkJsonSink>() {
                NodeKind::SparkJsonSink(r#gen::SparkJsonSinkExecNode {
                    sink: try_encode_message(datafusion_proto::protobuf::JsonSink::try_from(
                        sink.inner().as_ref(),
                    )?)?,
                    sort_order,
                    temporal_options: encode_file_temporal_options(sink.temporal_options()),
                })
            } else if let Some(sink) = data_sink.sink().downcast_ref::<TextSink>() {
                let input = try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    Arc::clone(data_sink.input()),
                )?;

                let base_config = try_encode_message(
                    datafusion_proto::protobuf::FileSinkConfig::try_from(sink.config())
                        .map_err(|e| plan_datafusion_err!("failed to encode text sink: {e}"))?,
                )?;
                let writer_options = sink.writer_options();
                let compression_type_variant =
                    self.try_encode_compression_type_variant(writer_options.compression)?;
                let line_sep = vec![writer_options.line_sep];
                let schema = try_encode_schema(data_sink.schema().as_ref())?;
                NodeKind::TextSink(r#gen::TextSinkExecNode {
                    input,
                    base_config,
                    schema,
                    line_sep,
                    compression_type_variant,
                    sort_order,
                })
            } else {
                return plan_err!("unsupported data sink node: {data_sink:?}");
            }
        } else if let Some(stream_collector) = node.downcast_ref::<StreamCollectorExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                stream_collector.input().clone(),
            )?;
            NodeKind::StreamCollector(r#gen::StreamCollectorExecNode { input })
        } else if let Some(stream_limit) = node.downcast_ref::<StreamLimitExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                stream_limit.input().clone(),
            )?;
            let skip = u64::try_from(stream_limit.skip()).map_err(|_| {
                plan_datafusion_err!("cannot encode skip value for StreamLimitExec")
            })?;
            let fetch = stream_limit
                .fetch()
                .map(u64::try_from)
                .transpose()
                .map_err(|_| {
                    plan_datafusion_err!("cannot encode fetch value for StreamLimitExec")
                })?;
            NodeKind::StreamLimit(r#gen::StreamLimitExecNode { input, skip, fetch })
        } else if let Some(stream_filter) = node.downcast_ref::<StreamFilterExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                stream_filter.input().clone(),
            )?;
            let predicate = try_encode_physical_expr_with_converter(
                self,
                proto_converter,
                stream_filter.predicate(),
            )?;
            NodeKind::StreamFilter(r#gen::StreamFilterExecNode { input, predicate })
        } else if let Some(stream_source_adapter) = node.downcast_ref::<StreamSourceAdapterExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                stream_source_adapter.input().clone(),
            )?;
            NodeKind::StreamSourceAdapter(r#gen::StreamSourceAdapterExecNode { input })
        } else if let Some(cardinality_check) = node.downcast_ref::<MergeCardinalityCheckExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                cardinality_check.input().clone(),
            )?;
            NodeKind::MergeCardinalityCheck(r#gen::MergeCardinalityCheckExecNode {
                input,
                target_row_id_col: cardinality_check.target_row_id_col().to_string(),
                target_present_col: cardinality_check.target_present_col().to_string(),
                source_present_col: cardinality_check.source_present_col().to_string(),
            })
        } else if let Some(generator) =
            node.downcast_ref::<sail_physical_plan::identity_generate::IdentityGenerateExec>()
        {
            NodeKind::IdentityGenerate(r#gen::IdentityGenerateExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    generator.input().clone(),
                )?,
                allocation_partitions: generator.allocation_partitions() as u64,
                columns: generator
                    .columns()
                    .iter()
                    .map(|column| r#gen::IdentityGenerateColumn {
                        output: column.output.clone(),
                        column_name: column.column_name.clone(),
                        mask_index: column.mask.map(|index| index as u64),
                        start: column.start,
                        step: column.step,
                        high_water_mark: column.high_water_mark,
                    })
                    .collect(),
            })
        } else if let Some(monotonic_id) = node.downcast_ref::<MonotonicIdExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                monotonic_id.input().clone(),
            )?;
            let schema = try_encode_schema(monotonic_id.schema().as_ref())?;
            NodeKind::MonotonicId(r#gen::MonotonicIdExecNode {
                input,
                column_name: monotonic_id.column_name().to_string(),
                schema,
            })
        } else if let Some(seeded_random) = node.downcast_ref::<SeededRandomExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                seeded_random.input().clone(),
            )?;
            let columns = seeded_random
                .columns()
                .iter()
                .map(|column| {
                    Ok(r#gen::SeededRandomColumn {
                        name: column.name.clone(),
                        expr: try_encode_physical_expr_with_converter(
                            self,
                            proto_converter,
                            &column.expr,
                        )?,
                        seed: self.try_encode_partition_seed(column.seed)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let schema = try_encode_schema(seeded_random.schema().as_ref())?;
            NodeKind::SeededRandom(r#gen::SeededRandomExecNode {
                input,
                columns,
                schema,
            })
        } else if let Some(spark_partition_id) = node.downcast_ref::<SparkPartitionIdExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                spark_partition_id.input().clone(),
            )?;
            let schema = try_encode_schema(spark_partition_id.schema().as_ref())?;
            NodeKind::SparkPartitionId(r#gen::SparkPartitionIdExecNode {
                input,
                column_name: spark_partition_id.column_name().to_string(),
                schema,
            })
        } else if let Some(resample) = node.downcast_ref::<RangePartitionResampleExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                resample.input().clone(),
            )?;
            NodeKind::RangePartitionResample(r#gen::RangePartitionResampleExecNode {
                input,
                fraction: resample.fraction(),
                partitions: resample.partitions().iter().map(|&p| p as u64).collect(),
            })
        } else if let Some(sample) = node.downcast_ref::<RangePartitionSampleExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                sample.input().clone(),
            )?;
            NodeKind::RangePartitionSample(r#gen::RangePartitionSampleExecNode {
                input,
                sample_size: sample.sample_size() as u64,
            })
        } else if let Some(split_points) = node.downcast_ref::<RangeSplitPointsExec>() {
            NodeKind::RangeSplitPoints(r#gen::RangeSplitPointsExecNode {
                sample: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    split_points.sample().clone(),
                )?,
                resample: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    split_points.resample().clone(),
                )?,
                options: Some(encode_range_sample_options(split_points.options())),
            })
        } else if let Some(decision) = node.downcast_ref::<RangeResampleDecisionExec>() {
            NodeKind::RangeResampleDecision(r#gen::RangeResampleDecisionExecNode {
                sample: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    decision.sample().clone(),
                )?,
                options: Some(encode_range_sample_options(decision.options())),
            })
        } else if let Some(resample) = node.downcast_ref::<RangeResampleExec>() {
            NodeKind::RangeResample(r#gen::RangeResampleExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    resample.input().clone(),
                )?,
                decisions: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    resample.decisions().clone(),
                )?,
            })
        } else if let Some(channel) = node.downcast_ref::<RangeChannelExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                channel.input().clone(),
            )?;
            let split_points = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                channel.split_points().clone(),
            )?;
            NodeKind::RangeChannel(r#gen::RangeChannelExecNode {
                input,
                split_points,
                ordering: Some(self.try_encode_lex_ordering(channel.ordering(), proto_converter)?),
            })
        } else if let Some(coalesce) = node.downcast_ref::<CoalesceExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                coalesce.input().clone(),
            )?;
            NodeKind::Coalesce(r#gen::CoalesceExecNode {
                input,
                output_partitions: u64::try_from(coalesce.output_partitions())
                    .map_err(|e| plan_datafusion_err!("{e}"))?,
            })
        } else if let Some(dv_rows_writer_exec) =
            node.downcast_ref::<DeletionVectorRowsWriterExec>()
        {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                dv_rows_writer_exec.input().clone(),
            )?;
            let adds_input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                dv_rows_writer_exec.adds_input().clone(),
            )?;
            let operation_json = if let Some(op) = dv_rows_writer_exec.operation() {
                Some(serde_json::to_string(op).map_err(|e| plan_datafusion_err!("{e}"))?)
            } else {
                None
            };
            NodeKind::DeletionVectorRowsWriter(r#gen::DeletionVectorRowsWriterExecNode {
                input,
                adds_input,
                table_url: dv_rows_writer_exec.table_url().to_string(),
                path_column: dv_rows_writer_exec.path_column().to_string(),
                row_index_column: dv_rows_writer_exec.row_index_column().to_string(),
                version: dv_rows_writer_exec.version(),
                random_prefix_length: dv_rows_writer_exec.random_prefix_length(),
                operation_json,
                partition_value_columns_json: dv_rows_writer_exec
                    .partition_value_columns()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| plan_datafusion_err!("{e}"))?,
                operation_mode: Self::try_encode_deletion_vector_row_operation_mode(
                    dv_rows_writer_exec.operation_mode(),
                ),
            })
        } else if let Some(iceberg_writer_exec) = node.downcast_ref::<IcebergWriterExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                iceberg_writer_exec.input().clone(),
            )?;
            let sink_mode = self.try_encode_physical_sink_mode(iceberg_writer_exec.sink_mode())?;
            let options = serde_json::to_string(iceberg_writer_exec.options())
                .map_err(|e| plan_datafusion_err!("failed to encode Iceberg options: {e}"))?;
            let write_context_json = serde_json::to_string(iceberg_writer_exec.write_context())
                .map_err(|error| {
                    plan_datafusion_err!("failed to encode Iceberg write context: {error}")
                })?;
            NodeKind::IcebergWriter(r#gen::IcebergWriterExecNode {
                input,
                table_url: iceberg_writer_exec.table_url().to_string(),
                partition_columns: iceberg_writer_exec
                    .partition_columns()
                    .iter()
                    .map(|field| self.try_encode_catalog_partition_field(field))
                    .collect::<Result<Vec<_>>>()?,
                sink_mode: Some(sink_mode),
                table_exists: iceberg_writer_exec.table_exists(),
                options,
                lakehouse_table_json: self
                    .try_encode_lakehouse_table(iceberg_writer_exec.lakehouse_table())?,
                row_level_mode: iceberg_writer_exec.row_level_mode().map(|mode| match mode {
                    sail_common_datafusion::datasource::RowLevelWriteMode::CopyOnWrite => {
                        r#gen::IcebergRowLevelWriteMode::CopyOnWrite as i32
                    }
                    sail_common_datafusion::datasource::RowLevelWriteMode::MergeOnRead => {
                        r#gen::IcebergRowLevelWriteMode::MergeOnRead as i32
                    }
                }),
                write_context_json,
            })
        } else if let Some(iceberg_commit_exec) = node.downcast_ref::<IcebergCommitExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                iceberg_commit_exec.input().clone(),
            )?;
            let expected_snapshot_id = iceberg_commit_exec.expected_snapshot_id();
            let commit_target = iceberg_commit_exec.commit_target();
            let (target_branch, stage_only, create_branch_if_missing) = match commit_target {
                sail_iceberg::wap::SnapshotCommitTarget::StageOnly => (None, true, false),
                sail_iceberg::wap::SnapshotCommitTarget::Branch {
                    name,
                    create_if_missing,
                } => (Some(name.clone()), false, *create_if_missing),
            };
            NodeKind::IcebergCommit(r#gen::IcebergCommitExecNode {
                input,
                table_url: iceberg_commit_exec.table_url().to_string(),
                lakehouse_table_json: self
                    .try_encode_lakehouse_table(iceberg_commit_exec.lakehouse_table())?,
                validate_read_snapshot: expected_snapshot_id.is_some(),
                expected_snapshot_id: expected_snapshot_id.flatten(),
                snapshot_update_kind: Self::try_encode_iceberg_snapshot_update_kind(
                    iceberg_commit_exec.snapshot_update_kind(),
                ),
                dynamic_partition_overwrite: iceberg_commit_exec.dynamic_partition_overwrite(),
                removed_data_file_paths: iceberg_commit_exec.removed_data_file_paths().to_vec(),
                referenced_data_file_paths: iceberg_commit_exec
                    .referenced_data_file_paths()
                    .to_vec(),
                table_replacement_json: iceberg_commit_exec.table_replacement().map(serde_json::to_string)
                    .transpose().map_err(|error| plan_datafusion_err!("failed to encode Iceberg replacement: {error}"))?,
                row_level_conflict_json: iceberg_commit_exec
                    .row_level_conflict()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|error| {
                        plan_datafusion_err!("failed to encode Iceberg row-level conflict: {error}")
                    })?,
                overwrite_filter: iceberg_commit_exec
                    .overwrite_filter()
                    .map(|filter| -> Result<_> {
                        Ok(r#gen::IcebergOverwriteFilter {
                            predicate_json: filter.to_json()?,
                        })
                    })
                    .transpose()?,
                target_branch,
                stage_only,
                create_branch_if_missing,
                output: Some(match iceberg_commit_exec.output() {
                    sail_iceberg::physical_plan::commit::commit_exec::CommitOutput::Command(output) =>
                        r#gen::iceberg_commit_exec_node::Output::CommandOutput(Self::encode_command_output(*output)),
                    sail_iceberg::physical_plan::commit::commit_exec::CommitOutput::RewriteDataFiles {
                        rewritten_data_files_count, rewritten_bytes_count, starting_sequence_number,
                    } => r#gen::iceberg_commit_exec_node::Output::RewriteDataFilesOutput(r#gen::IcebergRewriteDataFilesOutput {
                        schema: try_encode_schema(&iceberg_commit_exec.schema())?,
                        rewritten_data_files_count: *rewritten_data_files_count,
                        rewritten_bytes_count: *rewritten_bytes_count,
                        starting_sequence_number: *starting_sequence_number,
                    }),
                }),
            })
        } else if let Some(manifest_scan) = node.downcast_ref::<IcebergManifestScanExec>() {
            let snapshot_json = serde_json::to_string(manifest_scan.snapshot())
                .map_err(|e| plan_datafusion_err!("failed to encode Iceberg snapshot: {e}"))?;
            NodeKind::IcebergManifestScan(r#gen::IcebergManifestScanExecNode {
                table_url: manifest_scan.table_url().to_string(),
                snapshot_json,
                pruning_json: serde_json::to_string(manifest_scan.pruning()).map_err(|error| {
                    plan_datafusion_err!("failed to encode Iceberg pruning: {error}")
                })?,
            })
        } else if let Some(discovery) = node.downcast_ref::<IcebergDiscoveryExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                discovery.input().clone(),
            )?;
            NodeKind::IcebergDiscovery(r#gen::IcebergDiscoveryExecNode {
                input,
                table_url: discovery.table_url().to_string(),
                snapshot_id: discovery.snapshot_id(),
                input_partition_scan: discovery.input_partition_scan(),
            })
        } else if let Some(scan_by_files) = node.downcast_ref::<IcebergScanByDataFilesExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                scan_by_files.input().clone(),
            )?;
            let file_schema = try_encode_schema(scan_by_files.file_schema().as_ref())?;
            NodeKind::IcebergScanByDataFiles(r#gen::IcebergScanByDataFilesExecNode {
                input,
                table_url: scan_by_files.table_url().to_string(),
                file_schema,
                projection: scan_by_files
                    .projection()
                    .map(|projection| projection.iter().map(|index| *index as u64).collect())
                    .unwrap_or_default(),
                has_projection: scan_by_files.projection().is_some(),
                predicate: scan_by_files
                    .predicate()
                    .map(|predicate| {
                        try_encode_physical_expr_with_converter(self, proto_converter, predicate)
                    })
                    .transpose()?,
                limit: scan_by_files.limit().map(|limit| limit as u64),
                input_file_projection: self.try_encode_physical_projection_exprs(
                    scan_by_files.input_file_projection(),
                    proto_converter,
                )?,
                preserve_file_groups: scan_by_files.preserves_file_groups(),
            })
        } else if let Some(tasks) = node.downcast_ref::<IcebergFileTasksExec>() {
            NodeKind::IcebergFileTasks(r#gen::IcebergFileTasksExecNode {
                groups: tasks.serialized_groups()?,
            })
        } else if let Some(rewrite) =
            node.downcast_ref::<sail_delta_lake::physical_plan::DeltaOptimizeRewriteExec>()
        {
            NodeKind::DeltaOptimizeRewrite(r#gen::DeltaOptimizeRewriteExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    rewrite.input().clone(),
                )?,
                assignments: rewrite
                    .assignments()
                    .iter()
                    .map(|groups| r#gen::DeltaOptimizeGroupAssignment {
                        groups: groups.iter().map(|group| *group as u64).collect(),
                    })
                    .collect(),
            })
        } else if let Some(rewrite) = node.downcast_ref::<IcebergRewriteExec>() {
            NodeKind::IcebergRewrite(r#gen::IcebergRewriteExecNode {
                partial_progress: rewrite.partial_progress(),
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    rewrite.input().clone(),
                )?,
                assignments: rewrite
                    .assignments()
                    .iter()
                    .map(|groups| r#gen::IcebergRewriteGroupAssignment {
                        groups: groups.iter().map(|group| *group as u64).collect(),
                    })
                    .collect(),
            })
        } else if let Some(relation) = node.downcast_ref::<IcebergMetadataRelationExec>() {
            NodeKind::IcebergMetadataRelation(r#gen::IcebergMetadataRelationExecNode {
                schema: try_encode_schema(relation.original_schema().as_ref())?,
                scan: relation.serialized_scan()?,
            })
        } else if let Some(metadata_scan) = node.downcast_ref::<IcebergMetadataScanExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                Arc::clone(metadata_scan.input()),
            )?;
            NodeKind::IcebergMetadataScan(r#gen::IcebergMetadataScanExecNode { input })
        } else if let Some(statistics) = node.downcast_ref::<IcebergStatisticsExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                Arc::clone(statistics.input()),
            )?;
            NodeKind::IcebergStatistics(r#gen::IcebergStatisticsExecNode { input })
        } else if let Some(delete_apply) = node.downcast_ref::<IcebergDeleteApplyExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                delete_apply.input().clone(),
            )?;
            let positional_deletes_json = serde_json::to_string(delete_apply.positional_deletes())
                .map_err(|e| {
                    plan_datafusion_err!("failed to encode positional delete descriptors: {e}")
                })?;
            let equality_deletes_json = serde_json::to_string(delete_apply.equality_deletes())
                .map_err(|e| {
                    plan_datafusion_err!("failed to encode equality delete descriptors: {e}")
                })?;
            let iceberg_schema_json = serde_json::to_string(delete_apply.iceberg_schema())
                .map_err(|e| plan_datafusion_err!("failed to encode Iceberg schema: {e}"))?;
            let input_file_projection = self.try_encode_physical_projection_exprs(
                delete_apply.input_file_projection(),
                proto_converter,
            )?;
            let include_positional_deletes_json = if delete_apply
                .include_positional_deletes()
                .is_empty()
            {
                String::new()
            } else {
                serde_json::to_string(delete_apply.include_positional_deletes()).map_err(|e| {
                    plan_datafusion_err!(
                        "failed to encode include positional delete descriptors: {e}"
                    )
                })?
            };
            let include_equality_deletes_json =
                if delete_apply.include_equality_deletes().is_empty() {
                    String::new()
                } else {
                    serde_json::to_string(delete_apply.include_equality_deletes()).map_err(|e| {
                        plan_datafusion_err!(
                            "failed to encode include equality delete descriptors: {e}"
                        )
                    })?
                };
            NodeKind::IcebergDeleteApply(r#gen::IcebergDeleteApplyExecNode {
                input,
                data_file_path: delete_apply.data_file_path().to_string(),
                positional_deletes_json,
                equality_deletes_json,
                table_url: delete_apply.table_url().to_string(),
                iceberg_schema_json,
                input_file_projection,
                include_positional_deletes_json,
                include_equality_deletes_json,
            })
        } else if node.is::<UnsupportedIcebergRowScanExec>() {
            NodeKind::UnsupportedIcebergRowScanSchema(try_encode_schema(node.schema().as_ref())?)
        } else if let Some(merge_metadata) = node.downcast_ref::<IcebergMergeMetadataExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                merge_metadata.input().clone(),
            )?;
            NodeKind::IcebergMergeMetadata(r#gen::IcebergMergeMetadataExecNode {
                input,
                file_lineage: merge_metadata
                    .file_lineage()
                    .iter()
                    .map(|(path, lineage)| {
                        (
                            path.clone(),
                            r#gen::IcebergRowLineage {
                                first_row_id: lineage.first_row_id,
                                data_sequence_number: lineage.data_sequence_number,
                            },
                        )
                    })
                    .collect(),
                data_file_path: merge_metadata
                    .data_file_path()
                    .unwrap_or_default()
                    .to_string(),
                file_column_name: merge_metadata.file_column_name().map(ToString::to_string),
                row_index_column_name: merge_metadata
                    .row_index_column_name()
                    .map(ToString::to_string),
                row_lineage: merge_metadata
                    .row_lineage()
                    .map(|lineage| r#gen::IcebergRowLineage {
                        first_row_id: lineage.first_row_id,
                        data_sequence_number: lineage.data_sequence_number,
                    }),
                data_file_partition_spec_id: merge_metadata.data_file_partition_spec_id(),
                data_file_metadata_json: merge_metadata
                    .data_file_metadata_json()
                    .map(ToString::to_string),
            })
        } else if let Some(equality_writer) = node.downcast_ref::<IcebergEqualityDeleteWriterExec>()
        {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                equality_writer.input().clone(),
            )?;
            let table_properties_json = self.try_encode_json(
                equality_writer.table_properties(),
                "Iceberg table properties",
            )?;
            let write_context_json = serde_json::to_string(equality_writer.write_context())
                .map_err(|error| {
                    plan_datafusion_err!("failed to encode Iceberg write context: {error}")
                })?;
            NodeKind::IcebergEqualityDeleteWriter(r#gen::IcebergEqualityDeleteWriterExecNode {
                input,
                table_url: equality_writer.table_url().to_string(),
                table_properties_json,
                write_data_path: equality_writer.write_data_path().map(ToString::to_string),
                write_folder_storage_path: equality_writer
                    .write_folder_storage_path()
                    .map(ToString::to_string),
                lakehouse_table_json: self
                    .try_encode_lakehouse_table(equality_writer.lakehouse_table())?,
                write_context_json,
            })
        } else if let Some(python_exec) = node.downcast_ref::<PythonDataSourceExec>() {
            let schema = try_encode_schema(python_exec.schema().as_ref())?;
            let partitions = python_exec
                .partitions()
                .iter()
                .map(|p| r#gen::PythonDataSourceInputPartition {
                    partition_id: p.partition_id as u64,
                    data: p.data.clone(),
                })
                .collect();
            NodeKind::PythonDataSource(r#gen::PythonDataSourceExecNode {
                pickled_reader: python_exec.pickled_reader().to_vec(),
                schema,
                partitions,
            })
        } else if let Some(python_write_exec) = node.downcast_ref::<PythonDataSourceWriteExec>() {
            let schema = try_encode_schema(python_write_exec.input().schema().as_ref())?;
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                python_write_exec.input().clone(),
            )?;
            NodeKind::PythonDataSourceWrite(r#gen::PythonDataSourceWriteExecNode {
                pickled_writer: python_write_exec.pickled_writer().to_vec(),
                schema,
                is_arrow: python_write_exec.is_arrow(),
                input,
            })
        } else if let Some(python_commit_exec) =
            node.downcast_ref::<PythonDataSourceWriteCommitExec>()
        {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                python_commit_exec.input().clone(),
            )?;
            NodeKind::PythonDataSourceWriteCommit(r#gen::PythonDataSourceWriteCommitExecNode {
                pickled_writer: python_commit_exec.pickled_writer().to_vec(),
                expected_partitions: python_commit_exec.expected_partitions() as u64,
                input,
            })
        } else if let Some(catalog_command_exec) = node.downcast_ref::<CatalogCommandExec>() {
            let schema = try_encode_schema(catalog_command_exec.schema().as_ref())?;
            let command = serde_json::to_string(catalog_command_exec.command())
                .map_err(|e| plan_datafusion_err!("failed to encode CatalogCommand: {e}"))?;
            NodeKind::CatalogCommand(r#gen::CatalogCommandExecNode { schema, command })
        } else if let Some(procedure_exec) = node.downcast_ref::<LakeProcedureExec>() {
            procedure_exec.validate()?;
            sail_iceberg::physical_plan::validate_iceberg_procedure_call_identity(
                procedure_exec.input(),
                procedure_exec.call(),
            )?;
            let schema = try_encode_schema(procedure_exec.schema_ref().as_ref())?;
            let call = serde_json::to_string(procedure_exec.call())
                .map_err(|e| plan_datafusion_err!("failed to encode LakeProcedureCall: {e}"))?;
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                procedure_exec.input().clone(),
            )?;
            let root_placement = match procedure_exec.root_placement() {
                LakeProcedureRootPlacement::Coordinator => 0,
                LakeProcedureRootPlacement::Distributed => 1,
            };
            NodeKind::LakeProcedure(r#gen::LakeProcedureExecNode {
                schema,
                call,
                input,
                root_placement,
            })
        } else if let Some(exec) =
            node.downcast_ref::<sail_delta_lake::physical_plan::DeltaMaintenanceExec>()
        {
            NodeKind::DeltaMaintenance(r#gen::DeltaMaintenanceExecNode {
                input: exec
                    .input()
                    .map(|input| {
                        try_encode_physical_plan_with_converter(
                            self,
                            proto_converter,
                            input.clone(),
                        )
                    })
                    .transpose()?
                    .unwrap_or_default(),
                optimize_plan: exec
                    .optimize_plan()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| plan_datafusion_err!("failed to encode Delta OPTIMIZE plan: {e}"))?
                    .unwrap_or_default(),
                call: serde_json::to_string(exec.call()).map_err(|e| {
                    plan_datafusion_err!("failed to encode Delta maintenance call: {e}")
                })?,
                options: exec
                    .options()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                predicate: exec
                    .predicate()
                    .map(|predicate| {
                        try_encode_physical_expr_with_converter(
                            self,
                            proto_converter,
                            &predicate.expr,
                        )
                    })
                    .transpose()?,
                predicate_schema: exec
                    .predicate()
                    .map(|predicate| try_encode_schema(&predicate.schema))
                    .transpose()?,
            })
        } else if let Some(procedure_exec) = node.downcast_ref::<IcebergProcedureExec>() {
            procedure_exec.validate()?;
            let call = serde_json::to_string(procedure_exec.call()).map_err(|e| {
                plan_datafusion_err!("failed to encode Iceberg LakeProcedureCall: {e}")
            })?;
            let planned_table = procedure_exec.serialized_table()?;
            let rewrite_data_files = procedure_exec.serialized_rewrite_data_files()?;
            let table_stats = procedure_exec.serialized_table_stats()?;
            let predicate = procedure_exec.serialized_predicate()?;
            let input = procedure_exec
                .input()
                .map(|input| {
                    try_encode_physical_plan_with_converter(
                        self,
                        proto_converter,
                        Arc::clone(input),
                    )
                })
                .transpose()?
                .unwrap_or_default();
            NodeKind::IcebergProcedure(r#gen::IcebergProcedureExecNode {
                call,
                planned_table,
                input,
                rewrite_data_files,
                predicate,
                table_stats,
            })
        } else if let Some(table_stats) = node.downcast_ref::<IcebergTableStatsExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                Arc::clone(table_stats.input()),
            )?;
            let columns = table_stats.serialized_columns()?;
            NodeKind::IcebergTableStats(r#gen::IcebergTableStatsExecNode { input, columns })
        } else if let Some(write) = node.downcast_ref::<HivePartitionWriteExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                Arc::clone(write.input()),
            )?;
            NodeKind::HivePartitionWrite(r#gen::HivePartitionWriteExecNode { input })
        } else if let Some(file_delete_exec) = node.downcast_ref::<FileDeleteExec>() {
            NodeKind::FileDelete(r#gen::FileDeleteExecNode {
                object_store_url: file_delete_exec.object_store_url().as_str().to_string(),
                path: file_delete_exec.path().to_string(),
            })
        } else if let Some(write) = node.downcast_ref::<ParquetWriteExec>() {
            let options = gen_datafusion_common::TableParquetOptions::try_from(write.options())?;
            NodeKind::ParquetWrite(r#gen::ParquetWriteExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    write.input().clone(),
                )?,
                object_store_url: write.object_store_url().as_str().to_string(),
                table_path: write.table_path().to_string(),
                write_id: write.write_id().as_hyphenated().to_string(),
                partition_columns: write.partition_columns().to_vec(),
                options: try_encode_message(options)?,
                file_suffix: write.file_suffix().to_string(),
                ordering: write
                    .ordering()
                    .map(|ordering| self.try_encode_lex_ordering(ordering, proto_converter))
                    .transpose()?,
                write_sorting_columns: write.write_sorting_columns(),
                max_open_files_per_task: write.max_open_files_per_task().get() as u64,
                schema: try_encode_schema(write.data_schema().as_ref())?,
                max_records_per_file: write.max_records_per_file(),
                partition_time_zone: write.partition_time_zone().map(str::to_owned),
                partition_ansi_mode: Some(write.partition_ansi_mode()),
            })
        } else if let Some(commit) = node.downcast_ref::<FileWriteCommitExec>() {
            let (overwrite_mode, overwrite_static_prefix) =
                encode_file_write_overwrite_mode(commit.overwrite_mode());
            let catalog_commit = self.encode_catalog_file_commit(commit.catalog_commit());
            NodeKind::FileWriteCommit(Box::new(r#gen::FileWriteCommitExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    commit.input().clone(),
                )?,
                object_store_url: commit.object_store_url().as_str().to_string(),
                table_path: commit.table_path().to_string(),
                write_id: commit.write_id().as_hyphenated().to_string(),
                overwrite: commit.overwrite(),
                write_success_file: commit.write_success_file(),
                overwrite_mode,
                overwrite_static_prefix,
                catalog_commit,
            }))
        } else if let Some(writer) = node.downcast_ref::<StagedFileWriteExec>() {
            NodeKind::StagedFileWrite(r#gen::StagedFileWriteExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    writer.input().clone(),
                )?,
                object_store_url: writer.object_store_url().as_str().to_string(),
                staging_path: writer.staging_path().to_string(),
            })
        } else if let Some(commit) = node.downcast_ref::<StagedFileWriteCommitExec>() {
            let (overwrite_mode, overwrite_static_prefix) =
                encode_file_write_overwrite_mode(commit.overwrite_mode());
            let catalog_commit = self.encode_catalog_file_commit(commit.catalog_commit());
            NodeKind::StagedFileWriteCommit(Box::new(r#gen::StagedFileWriteCommitExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    commit.input().clone(),
                )?,
                object_store_url: commit.object_store_url().as_str().to_string(),
                table_path: commit.table_path().to_string(),
                write_id: commit.write_id().as_hyphenated().to_string(),
                overwrite_mode,
                overwrite_static_prefix,
                catalog_commit,
            }))
        } else if let Some(barrier_exec) = node.downcast_ref::<BarrierExec>() {
            let preconditions = barrier_exec
                .preconditions()
                .iter()
                .map(|child| {
                    try_encode_physical_plan_with_converter(self, proto_converter, child.clone())
                })
                .collect::<Result<_>>()?;
            let plan = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                barrier_exec.plan().clone(),
            )?;
            NodeKind::Barrier(r#gen::BarrierExecNode {
                preconditions,
                plan,
            })
        } else {
            return plan_err!("unsupported physical plan node: {node:?}");
        };
        let node = ExtendedPhysicalPlanNode {
            node_kind: Some(node_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode plan: {e}"))
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        // Driver-local tasks do not have the worker's default function registry.
        // Empty definitions use the same built-ins as a default DataFusion session.
        if buf.is_empty() {
            static DEFAULT_FUNCTIONS: LazyLock<HashMap<String, Arc<ScalarUDF>>> =
                LazyLock::new(|| {
                    let mut functions = HashMap::new();
                    for udf in SessionStateDefaults::default_scalar_functions() {
                        for name in std::iter::once(udf.name())
                            .chain(udf.aliases().iter().map(String::as_str))
                        {
                            functions.insert(name.to_string(), Arc::clone(&udf));
                        }
                    }
                    functions
                });
            if let Some(udf) = DEFAULT_FUNCTIONS.get(name) {
                return Ok(Arc::clone(udf));
            }
        }
        let udf = ExtendedScalarUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udf: {e}"))?;
        let ExtendedScalarUdf { udf_kind } = udf;
        let udf_kind = match udf_kind {
            Some(x) => x,
            None => return plan_err!("ExtendedScalarUdf: no UDF found for {name}"),
        };
        match udf_kind {
            UdfKind::Standard(r#gen::StandardUdf {}) => {
                if let Some(kind) = sail_function::scalar::jev::JevKind::from_name(name) {
                    return Ok(Arc::new(kind.udf()));
                }
            }
            UdfKind::PySpark(r#gen::PySparkUdf {
                kind,
                name,
                payload,
                deterministic,
                input_types,
                output_type,
                config,
            }) => {
                let kind = self.try_decode_pyspark_udf_kind(kind)?;
                let input_types = input_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let output_type = self.try_decode_data_type(&output_type)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(&config)?,
                    None => return plan_err!("missing config for PySparkUDF"),
                };
                let udf = PySparkUDF::new(
                    kind,
                    name,
                    payload,
                    deterministic,
                    input_types,
                    output_type,
                    Arc::new(config),
                );
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::PySparkCoGroupMap(r#gen::PySparkCoGroupMapUdf {
                name,
                payload,
                deterministic,
                left_types,
                left_names,
                right_types,
                right_names,
                output_type,
                is_pandas,
                config,
            }) => {
                let left_types = left_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let right_types = right_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let output_type = self.try_decode_data_type(&output_type)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(&config)?,
                    None => return plan_err!("missing config for PySparkCoGroupMapUDF"),
                };
                let udf = PySparkCoGroupMapUDF::try_new(
                    name,
                    payload,
                    deterministic,
                    left_types,
                    left_names,
                    right_types,
                    right_names,
                    output_type,
                    is_pandas,
                    Arc::new(config),
                )?;
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::DropStructField(r#gen::DropStructFieldUdf { field_names }) => {
                let udf = DropStructField::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::Explode(r#gen::ExplodeUdf { name }) => {
                let kind = explode_name_to_kind(&name)?;
                let udf = Explode::new(kind);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::XpathTyped(r#gen::XpathTypedUdf { name }) => {
                let kind = xpath_typed_name_to_kind(&name)?;
                let udf = XpathTyped::new(kind);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::VariantToJson(r#gen::SparkToJsonUdf {
                session_timezone, ..
            }) => {
                let udf = VariantToJsonUdf::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToJson(r#gen::SparkToJsonUdf {
                session_timezone,
                ignore_null_fields,
            }) => {
                let udf = ToJson::new(Arc::from(session_timezone))
                    .with_ignore_null_fields(ignore_null_fields.unwrap_or(true));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToXml(r#gen::SparkToXmlUdf { session_timezone }) => {
                let udf = ToXml::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkSchemaOfXml(r#gen::SparkSchemaOfXmlUdf {
                case_sensitive,
                timestamp_ntz,
            }) => {
                return Ok(Arc::new(ScalarUDF::from(SchemaOfXml::new(
                    case_sensitive,
                    timestamp_ntz,
                ))));
            }
            UdfKind::SparkFromXml(r#gen::SparkFromXmlUdf {
                session_timezone,
                default_timestamp_ntz,
            }) => {
                let udf = FromXml::new(Arc::from(session_timezone))
                    .with_timestamp_ntz(default_timestamp_ntz);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkUnixTimestamp(r#gen::SparkUnixTimestampUdf {
                session_timezone,
                ansi_mode,
            }) => {
                let udf = UnixTimestamp::new(Arc::from(session_timezone), ansi_mode);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkSequence(r#gen::SparkSequenceUdf {
                session_timezone,
                ansi_mode,
            }) => {
                let udf = Sequence::new(Arc::from(session_timezone), ansi_mode);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkFloatToDecimal(r#gen::SparkFloatToDecimalUdf {
                precision,
                scale,
                null_on_overflow,
            }) => {
                let precision = u8::try_from(precision)
                    .map_err(|_| plan_datafusion_err!("invalid decimal precision: {precision}"))?;
                let scale = i8::try_from(scale)
                    .map_err(|_| plan_datafusion_err!("invalid decimal scale: {scale}"))?;
                let udf = FloatToDecimal::new(precision, scale, null_on_overflow);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkMapFromArrays(r#gen::SparkMapFromArraysUdf { last_value_wins }) => {
                let udf = map_from::MapFromArrays::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkMapFromEntries(r#gen::SparkMapFromEntriesUdf { last_value_wins }) => {
                let udf = map_from::MapFromEntries::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::StrToMap(r#gen::StrToMapUdf { last_value_wins }) => {
                let udf = StrToMap::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::StructFunction(r#gen::StructFunctionUdf { field_names }) => {
                let udf = StructFromFields::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::ArraysZip(r#gen::ArraysZipUdf { field_names }) => {
                let udf = ArraysZip::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::UpdateStructField(r#gen::UpdateStructFieldUdf { field_names }) => {
                let udf = UpdateStructField::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkCast(r#gen::SparkCastUdf {
                target_field,
                timezone,
                ansi_mode,
                is_try,
                uses_query_start,
                strict,
            }) => {
                let target_field = try_decode_field_ref(&target_field)?;
                return Ok(Arc::new(ScalarUDF::from(SparkCast::new(
                    target_field,
                    timezone.map(Arc::from),
                    ansi_mode,
                    is_try,
                    uses_query_start,
                    strict,
                ))));
            }
            UdfKind::SparkClock(r#gen::SparkClockUdf {
                kind,
                timezone,
                time_unit,
                precision,
                day_offset,
                is_ltz,
                tod_micros,
                embedded_tz,
            }) => {
                let proto_kind = r#gen::ClockKind::try_from(kind)
                    .map_err(|_| plan_datafusion_err!("invalid SparkClockUdf kind: {kind}"))?;
                let clock_kind = match proto_kind {
                    r#gen::ClockKind::CurrentTimeZone => ClockKind::CurrentTimeZone,
                    r#gen::ClockKind::CurrentTimestamp => {
                        let tu = time_unit.ok_or_else(|| {
                            plan_datafusion_err!("SparkClockUdf CurrentTimestamp missing time_unit")
                        })?;
                        let time_unit: TimeUnit = gen_datafusion_common::TimeUnit::try_from(tu)
                            .map_err(|_| {
                                plan_datafusion_err!("invalid SparkClockUdf time_unit: {tu}")
                            })?
                            .into();
                        ClockKind::CurrentTimestamp { time_unit }
                    }
                    r#gen::ClockKind::CurrentDate => {
                        let day_offset = i8::try_from(day_offset).map_err(|_| {
                            plan_datafusion_err!("invalid SparkClockUdf day_offset: {day_offset}")
                        })?;
                        ClockKind::CurrentDate { day_offset }
                    }
                    r#gen::ClockKind::CurrentTime => {
                        let precision = u8::try_from(precision)
                            .ok()
                            .filter(|&p| p <= 9)
                            .ok_or_else(|| {
                                plan_datafusion_err!("invalid SparkClockUdf precision: {precision}")
                            })?;
                        ClockKind::CurrentTime { precision }
                    }
                    r#gen::ClockKind::LocalTimestamp => {
                        let precision = u8::try_from(precision)
                            .ok()
                            .filter(|&p| p <= 9)
                            .ok_or_else(|| {
                                plan_datafusion_err!("invalid SparkClockUdf precision: {precision}")
                            })?;
                        ClockKind::LocalTimestamp { precision }
                    }
                    r#gen::ClockKind::LocalDateMidnight => {
                        let day_offset = i8::try_from(day_offset).map_err(|_| {
                            plan_datafusion_err!("invalid SparkClockUdf day_offset: {day_offset}")
                        })?;
                        ClockKind::LocalDateMidnight { day_offset, is_ltz }
                    }
                    r#gen::ClockKind::LocalTimeToday => ClockKind::LocalTimeToday {
                        tod_micros,
                        embedded_tz: embedded_tz.map(Arc::from),
                    },
                };
                return Ok(Arc::new(ScalarUDF::from(SparkClock::new(
                    clock_kind,
                    timezone.map(Arc::from),
                ))));
            }
            UdfKind::SparkFormattedParse(r#gen::SparkFormattedParseUdf {
                kind,
                timezone,
                ansi_mode,
                is_try,
            }) => {
                let kind = r#gen::FormattedParseKind::try_from(kind).map_err(|_| {
                    plan_datafusion_err!("invalid SparkFormattedParseUdf kind: {kind}")
                })?;
                let udf = match kind {
                    r#gen::FormattedParseKind::Date => ScalarUDF::from(Date::from_parts(
                        is_try,
                        timezone.map(Arc::from),
                        ansi_mode,
                    )),
                    r#gen::FormattedParseKind::TimestampLtz => ScalarUDF::from(
                        Timestamp::try_new(timezone.map(Arc::from), ansi_mode, is_try)?
                            .with_is_ltz(true),
                    ),
                    r#gen::FormattedParseKind::TimestampNtz => ScalarUDF::from(
                        Timestamp::try_new(timezone.map(Arc::from), ansi_mode, is_try)?
                            .with_is_ltz(false),
                    ),
                    r#gen::FormattedParseKind::Time => ScalarUDF::from(Time::new(is_try)),
                };
                return Ok(Arc::new(udf));
            }
            UdfKind::SparkTimeAddInterval(r#gen::SparkTimeAddIntervalUdf {
                is_subtract,
                is_try,
                target_precision,
            }) => {
                let target_precision = u8::try_from(target_precision)
                    .ok()
                    .filter(|&p| p <= 9)
                    .ok_or_else(|| {
                        plan_datafusion_err!(
                            "invalid SparkTimeAddIntervalUdf target_precision: {target_precision}"
                        )
                    })?;
                return Ok(Arc::new(ScalarUDF::from(TimeAddInterval::new(
                    is_subtract,
                    is_try,
                    target_precision,
                ))));
            }
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone,
                ansi_mode,
                nullable: _,
            }) => {
                let tz_arc = || Arc::from(timezone.as_deref().unwrap_or("UTC"));
                let ansi = ansi_mode.unwrap_or(false);
                let udf: ScalarUDF = match name {
                    "date_trunc" | "datetrunc" => {
                        ScalarUDF::from(DateTrunc::new().with_timezone(timezone.map(Arc::from)))
                    }
                    "spark_date_part" | "date_part" | "datepart" | "extract" => {
                        ScalarUDF::from(DatePart::from_parts(timezone.map(Arc::from), false))
                    }
                    "spark_integer_date_part" => {
                        ScalarUDF::from(DatePart::from_parts(timezone.map(Arc::from), true))
                    }
                    "spark_date_format" | "date_format" => {
                        ScalarUDF::from(DateFormat::new(tz_arc()))
                    }
                    "from_unixtime" => ScalarUDF::from(FromUnixTime::new(tz_arc())),
                    "make_date" => ScalarUDF::from(MakeDate::new(ansi)),
                    "make_timestamp_ltz" => ScalarUDF::from(MakeTimestamp::new(
                        timezone.map(Arc::from),
                        true,
                        ansi,
                        false,
                    )),
                    "try_make_timestamp_ltz" => ScalarUDF::from(MakeTimestamp::new(
                        timezone.map(Arc::from),
                        true,
                        ansi,
                        true,
                    )),
                    "make_timestamp_ntz" => ScalarUDF::from(MakeTimestamp::new(
                        timezone.map(Arc::from),
                        false,
                        ansi,
                        false,
                    )),
                    "try_make_timestamp_ntz" => ScalarUDF::from(MakeTimestamp::new(
                        timezone.map(Arc::from),
                        false,
                        ansi,
                        true,
                    )),
                    "timestampdiff" => ScalarUDF::from(TimestampDiff::new(tz_arc())),
                    "months_between" => ScalarUDF::from(MonthsBetween::new(tz_arc(), ansi)),
                    "spark_date_add_interval" => {
                        ScalarUDF::from(DateAddInterval::new(tz_arc(), false, ansi, false))
                    }
                    "spark_date_sub_interval" => {
                        ScalarUDF::from(DateAddInterval::new(tz_arc(), true, ansi, false))
                    }
                    "spark_try_date_add_interval" => {
                        ScalarUDF::from(DateAddInterval::new(tz_arc(), false, ansi, true))
                    }
                    "spark_try_date_sub_interval" => {
                        ScalarUDF::from(DateAddInterval::new(tz_arc(), true, ansi, true))
                    }
                    "spark_timestamp_add_interval" => {
                        ScalarUDF::from(TimestampAddInterval::from_parts(
                            false,
                            ansi_mode.unwrap_or(true),
                            timezone.map(Arc::from),
                        ))
                    }
                    "spark_try_timestamp_add_interval" => ScalarUDF::from(
                        TimestampAddInterval::from_parts(true, ansi, timezone.map(Arc::from)),
                    ),
                    _ => return plan_err!("unknown SparkContextUdf: {name}"),
                };
                return Ok(Arc::new(udf));
            }
            UdfKind::SparkCeil(r#gen::SparkCeilUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Ceil::new(ansi_mode))));
            }
            UdfKind::SparkFloor(r#gen::SparkFloorUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Floor::new(ansi_mode))));
            }
            UdfKind::SparkFromCsv(r#gen::SparkFromCsvUdf {
                session_timezone,
                default_timestamp_ntz,
            }) => {
                let udf = FromCSV::new(Arc::from(session_timezone))
                    .with_timestamp_ntz(default_timestamp_ntz);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToCsv(r#gen::SparkToCsvUdf { session_timezone }) => {
                let udf = ToCsv::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkFromJson(r#gen::SparkFromJsonUdf {
                session_timezone,
                default_timestamp_ntz,
            }) => {
                let udf = FromJson::new(Arc::from(session_timezone))
                    .with_timestamp_ntz(default_timestamp_ntz);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkSchemaOfTemporal(r#gen::SparkSchemaOfTemporalUdf { timestamp_ntz }) => {
                let udf: ScalarUDF = match name {
                    "spark_schema_of_json" | "schema_of_json" => {
                        ScalarUDF::from(SchemaOfJson::new().with_timestamp_ntz(timestamp_ntz))
                    }
                    "schema_of_csv" => {
                        ScalarUDF::from(SchemaOfCsv::new().with_timestamp_ntz(timestamp_ntz))
                    }
                    _ => return plan_err!("unknown SparkSchemaOfTemporalUdf: {name}"),
                };
                return Ok(Arc::new(udf));
            }
            UdfKind::SparkVariantGet(r#gen::SparkVariantGetUdf {
                safe,
                timezone,
                default_timestamp_ntz,
            }) => {
                let timezone = timezone.as_deref().unwrap_or("UTC").into();
                return Ok(Arc::new(ScalarUDF::from(
                    VariantGet::new(safe, timezone).with_timestamp_ntz(default_timestamp_ntz),
                )));
            }
            UdfKind::SparkNextDay(r#gen::SparkNextDayUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(NextDay::new(ansi_mode))));
            }
            UdfKind::SparkWindowBuckets(r#gen::SparkWindowBucketsUdf {
                window_duration,
                slide_duration,
                start_time,
            }) => {
                return Ok(Arc::new(ScalarUDF::from(WindowBuckets::new(
                    window_duration,
                    slide_duration,
                    start_time,
                ))));
            }
            UdfKind::SparkToNumber(r#gen::SparkToNumberUdf { safe }) => {
                return Ok(Arc::new(ScalarUDF::from(ToNumber::new(safe))));
            }
            UdfKind::SparkToChar(r#gen::SparkToCharUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(ToChar::new(ansi_mode))));
            }
            UdfKind::SparkAbs(r#gen::SparkAbsUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Abs::new(ansi_mode))));
            }
            UdfKind::SparkBin(r#gen::SparkBinUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Bin::new(ansi_mode))));
            }
            UdfKind::SparkPmod(r#gen::SparkPmodUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Pmod::new(ansi_mode))));
            }
            UdfKind::SparkNegative(r#gen::SparkNegativeUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Negative::new(ansi_mode))));
            }
            UdfKind::ConvertTz(r#gen::ConvertTzUdf { output_ltz }) => {
                return Ok(Arc::new(ScalarUDF::from(ConvertTz::with_output_ltz(
                    output_ltz,
                ))));
            }
            UdfKind::SparkParseJson(r#gen::SparkParseJsonUdf { safe }) => {
                return Ok(Arc::new(ScalarUDF::from(ParseJson::new(safe))));
            }
            UdfKind::UuidCast(r#gen::UuidCastUdf { target, safe }) => {
                return Ok(Arc::new(ScalarUDF::from(
                    sail_common_datafusion::uuid::UuidCast::new(
                        try_decode_field_ref(&target)?,
                        safe,
                    ),
                )));
            }
            UdfKind::MetadataPreserving(r#gen::MetadataPreservingUdf {
                inner_name,
                inner_buf,
                shape,
            }) => {
                use sail_common_datafusion::udf::{MetadataPreservingScalarUdf, MetadataShape};
                let inner = self.try_decode_udf(&inner_name, &inner_buf)?;
                let shape = match r#gen::MetadataPreservingShape::try_from(shape)
                    .map_err(|_| plan_datafusion_err!("invalid MetadataPreservingShape: {shape}"))?
                {
                    r#gen::MetadataPreservingShape::DirectAll => MetadataShape::DirectAll,
                    r#gen::MetadataPreservingShape::DirectFirst => MetadataShape::DirectFirst,
                    r#gen::MetadataPreservingShape::ListElemExtract => {
                        MetadataShape::ListElemExtract
                    }
                    r#gen::MetadataPreservingShape::ListPreserveFirst => {
                        MetadataShape::ListPreserveFirst
                    }
                    r#gen::MetadataPreservingShape::ListAppendElem => MetadataShape::ListAppendElem,
                    r#gen::MetadataPreservingShape::ListPrependElem => {
                        MetadataShape::ListPrependElem
                    }
                    r#gen::MetadataPreservingShape::ListWrapFirstElem => {
                        MetadataShape::ListWrapFirstElem
                    }
                    r#gen::MetadataPreservingShape::ListMergeAll => MetadataShape::ListMergeAll,
                    r#gen::MetadataPreservingShape::FlattenList => MetadataShape::FlattenList,
                    r#gen::MetadataPreservingShape::MapKeys => MetadataShape::MapKeys,
                    r#gen::MetadataPreservingShape::MapValues => MetadataShape::MapValues,
                    r#gen::MetadataPreservingShape::Unspecified => {
                        return plan_err!("unspecified MetadataPreservingShape for {inner_name}");
                    }
                };
                return Ok(MetadataPreservingScalarUdf::wrap(inner, shape));
            }
            UdfKind::PreserveTypeMetadata(r#gen::PreserveTypeMetadataUdf { metadata }) => {
                use sail_common_datafusion::udf::PreserveTypeMetadataUdf;
                let btree = metadata.into_iter().collect();
                return Ok(Arc::new(ScalarUDF::new_from_impl(
                    PreserveTypeMetadataUdf::new(btree),
                )));
            }
            UdfKind::SparkStructRename(r#gen::SparkStructRenameUdf { target_type }) => {
                let target_type = self.try_decode_data_type(&target_type)?;
                return Ok(Arc::new(ScalarUDF::from(StructRename::new(target_type))));
            }
        };
        match name {
            "array_element" => Ok(Arc::new(ScalarUDF::from(ArrayElement::new()))),
            "spark_array_element" => Ok(Arc::new(ScalarUDF::from(CollectionElement::array()))),
            "spark_map_element" => Ok(Arc::new(ScalarUDF::from(CollectionElement::map()))),
            "map_explode_entry" => Ok(Arc::new(ScalarUDF::from(MapExplodeEntry::default()))),
            "map_extract" => Ok(Arc::new(ScalarUDF::from(MapExtract::new()))),
            "array_item_with_position" => {
                Ok(Arc::new(ScalarUDF::from(ArrayItemWithPosition::new())))
            }
            "array_struct_field" => Ok(Arc::new(ScalarUDF::from(ArrayStructField::new()))),
            "array_min" => Ok(Arc::new(ScalarUDF::from(ArrayMin::new()))),
            "array_max" => Ok(Arc::new(ScalarUDF::from(ArrayMax::new()))),
            "array_intersect" | "list_intersect" => {
                Ok(Arc::new(ScalarUDF::from(ArrayIntersect::new())))
            }
            "spark_array_position" | "array_position" => {
                Ok(Arc::new(ScalarUDF::from(ArrayPosition::new())))
            }
            "spark_array_compact" => Ok(Arc::new(ScalarUDF::from(ArrayCompact::new()))),
            "spark_cast_string_to_int32" => Ok(Arc::new(ScalarUDF::from(CastStringToInt32::new()))),
            "sail_hive_partition_value" => {
                Ok(Arc::new(ScalarUDF::from(HivePartitionValue::default())))
            }
            "vector_cosine_similarity" => {
                Ok(Arc::new(ScalarUDF::from(VectorCosineSimilarity::new())))
            }
            "vector_inner_product" => Ok(Arc::new(ScalarUDF::from(VectorInnerProduct::new()))),
            "vector_l2_distance" => Ok(Arc::new(ScalarUDF::from(VectorL2Distance::new()))),
            "vector_norm" => Ok(Arc::new(ScalarUDF::from(VectorNorm::new()))),
            "vector_normalize" => Ok(Arc::new(ScalarUDF::from(VectorNormalize::new()))),
            "bitmap_count" => Ok(Arc::new(ScalarUDF::from(BitmapCount::new()))),
            "coalesce" => Ok(Arc::new(ScalarUDF::from(CoalesceFunc::new()))),
            "upper" => Ok(Arc::new(ScalarUDF::from(UpperFunc::new()))),
            "lower" => Ok(Arc::new(ScalarUDF::from(LowerFunc::new()))),
            "btrim" | "trim" => Ok(Arc::new(ScalarUDF::from(BTrimFunc::new()))),
            "ltrim" => Ok(Arc::new(ScalarUDF::from(LtrimFunc::new()))),
            "rtrim" => Ok(Arc::new(ScalarUDF::from(RtrimFunc::new()))),
            "replace" => Ok(Arc::new(ScalarUDF::from(ReplaceFunc::new()))),
            "format_string" => Ok(Arc::new(ScalarUDF::from(FormatStringFunc::new()))),
            "greatest" => Ok(Arc::new(ScalarUDF::from(GreatestFunc::new()))),
            "least" => Ok(Arc::new(ScalarUDF::from(LeastFunc::new()))),
            "length" => Ok(Arc::new(ScalarUDF::from(SparkLengthFunc::new()))),
            "levenshtein" => Ok(Arc::new(ScalarUDF::from(Levenshtein::new()))),
            "make_valid_utf8" => Ok(Arc::new(ScalarUDF::from(MakeValidUtf8::new()))),
            "make_valid_utf8_preserving_nullability" => Ok(Arc::new(ScalarUDF::from(
                MakeValidUtf8::preserving_nullability(),
            ))),
            "spark_bit_length" => Ok(Arc::new(ScalarUDF::from(BitLength::new()))),
            "spark_octet_length" => Ok(Arc::new(ScalarUDF::from(OctetLength::new()))),
            "canonicalize_map" => Ok(Arc::new(ScalarUDF::from(CanonicalizeMap::new()))),
            "map_entries" => Ok(Arc::new(ScalarUDF::from(MapEntries::new()))),
            "map_from_arrays" => Ok(Arc::new(ScalarUDF::from(MapFromArrays::new()))),
            "map_from_entries" => Ok(Arc::new(ScalarUDF::from(MapFromEntries::new()))),
            "multi_expr" => Ok(Arc::new(ScalarUDF::from(MultiExpr::new()))),
            "mixed_numeric_add" | "mixed_numeric_subtract" | "mixed_numeric_multiply" => {
                let function = MixedNumeric::from_name(name).ok_or_else(|| {
                    datafusion::common::internal_datafusion_err!(
                        "invalid mixed numeric function {name}"
                    )
                })?;
                Ok(Arc::new(ScalarUDF::from(function)))
            }
            "correlation_cast" => Ok(Arc::new(ScalarUDF::from(CorrelationCast::new()))),
            "normalize_float_keys" => Ok(Arc::new(ScalarUDF::from(NormalizeFloatKeys::new()))),
            "normalize_nan_and_zero" => Ok(Arc::new(ScalarUDF::from(
                NormalizeFloatKeys::nan_and_zero(),
            ))),
            "spark_order_key" => Ok(Arc::new(ScalarUDF::from(SparkOrderKey::new(false)))),
            "spark_order_key_desc" => Ok(Arc::new(ScalarUDF::from(SparkOrderKey::new(true)))),
            "raise_error" => Ok(Arc::new(ScalarUDF::from(RaiseError::new()))),
            "scalar_subquery_result" => Ok(Arc::new(ScalarUDF::from(ScalarSubqueryResult::new()))),
            "random_poisson" => Ok(Arc::new(ScalarUDF::from(RandPoisson::new()))),
            "randn" => Ok(Arc::new(ScalarUDF::from(Randn::new()))),
            "spark_cast_to_variant" => Ok(Arc::new(ScalarUDF::from(CastToVariant::new()))),
            "is_variant_null" => Ok(Arc::new(ScalarUDF::from(IsVariantNullUdf::new()))),
            "variant_to_json" => Ok(Arc::new(ScalarUDF::from(VariantToJsonUdf::default()))),
            "spark_variant_explode" => Ok(Arc::new(ScalarUDF::from(VariantExplodeUdf::new()))),
            "to_variant_object" => Ok(Arc::new(ScalarUDF::from(ToVariantObjectUdf::new()))),
            "schema_of_variant" => Ok(Arc::new(ScalarUDF::from(SchemaOfVariantUdf::new()))),
            "random" | "rand" => Ok(Arc::new(ScalarUDF::from(Random::new()))),
            "randstr" => Ok(Arc::new(ScalarUDF::from(Randstr::new()))),
            "uuid" => Ok(Arc::new(ScalarUDF::from(Uuid::new()))),
            "format_number" => Ok(Arc::new(ScalarUDF::from(FormatNumber::new()))),
            "soundex" => Ok(Arc::new(ScalarUDF::from(Soundex::new()))),
            "to_base32" => Ok(Arc::new(ScalarUDF::from(ToBase32::new()))),
            "from_base32" => Ok(Arc::new(ScalarUDF::from(FromBase32::new()))),
            "jaro_winkler_similarity" => {
                Ok(Arc::new(ScalarUDF::from(JaroWinklerSimilarity::new())))
            }
            "quote" => Ok(Arc::new(ScalarUDF::from(Quote::new()))),
            "st_asbinary" => Ok(Arc::new(ScalarUDF::from(StAsBinary::new()))),
            "st_geomfromwkb" => Ok(Arc::new(ScalarUDF::from(StGeomFromWKB::new()))),
            "st_geogfromwkb" => Ok(Arc::new(ScalarUDF::from(StGeogFromWKB::new()))),
            "spark_array" | "spark_make_array" | "array" => {
                Ok(Arc::new(ScalarUDF::from(ArrayFromValues::new())))
            }
            "spark_concat" | "concat" | "array_concat" => {
                Ok(Arc::new(ScalarUDF::from(Concat::new())))
            }
            "spark_split" | "split" => Ok(Arc::new(ScalarUDF::from(Split::new()))),
            "regexp_extract" => Ok(Arc::new(ScalarUDF::from(RegexpExtract::new()))),
            "regexp_extract_all" => Ok(Arc::new(ScalarUDF::from(RegexpExtractAll::new()))),
            "sentences" => Ok(Arc::new(ScalarUDF::from(Sentences::new()))),
            "spark_hex" | "hex" => Ok(Arc::new(ScalarUDF::from(SparkHex::new()))),
            "spark_unhex" | "unhex" => Ok(Arc::new(ScalarUDF::from(UnHex::new()))),
            "spark_murmur3_hash" | "hash" => Ok(Arc::new(ScalarUDF::from(Murmur3Hash::new()))),
            "spark_reverse" | "reverse" => Ok(Arc::new(ScalarUDF::from(Reverse::new()))),
            "spark_xxhash64" | "xxhash64" => Ok(Arc::new(ScalarUDF::from(SparkXxhash64::new()))),
            "hll_sketch_estimate" => Ok(Arc::new(ScalarUDF::from(HllSketchEstimate::new()))),
            "hll_union" => Ok(Arc::new(ScalarUDF::from(HllUnion::new()))),
            "hmac" => Ok(Arc::new(ScalarUDF::from(Hmac::new()))),
            "input_file_block_length" => {
                Ok(Arc::new(ScalarUDF::from(InputFileBlockLengthFunc::new())))
            }
            "input_file_block_start" => {
                Ok(Arc::new(ScalarUDF::from(InputFileBlockStartFunc::new())))
            }
            "input_file_name" => Ok(Arc::new(ScalarUDF::from(InputFileNameFunc::new()))),
            "theta_difference" => Ok(Arc::new(ScalarUDF::from(ThetaDifference::new()))),
            "theta_intersection" => Ok(Arc::new(ScalarUDF::from(ThetaIntersection::new()))),
            "theta_sketch_estimate" => Ok(Arc::new(ScalarUDF::from(ThetaSketchEstimate::new()))),
            "theta_union" => Ok(Arc::new(ScalarUDF::from(ThetaUnion::new()))),
            "spark_sha1" | "sha" | "sha1" => Ok(Arc::new(ScalarUDF::from(SparkSha1::new()))),
            "crc32" => Ok(Arc::new(ScalarUDF::from(SparkCrc32::new()))),
            "overlay" => Ok(Arc::new(ScalarUDF::from(OverlayFunc::new()))),
            "repeat" => Ok(Arc::new(ScalarUDF::from(RepeatFunc::new()))),
            "spark_rlike" => Ok(Arc::new(ScalarUDF::from(RLike::default()))),
            "rewrite_like_pattern" => Ok(Arc::new(ScalarUDF::from(RewriteLikePatternFunc::new()))),
            "json_tuple" => Ok(Arc::new(ScalarUDF::from(JsonTuple::new()))),
            "json_length" | "json_len" => Ok(sail_function::scalar::json::json_length_udf()),
            "json_as_text" => Ok(sail_function::scalar::json::json_as_text_udf()),
            "json_object_keys" | "json_keys" => {
                Ok(sail_function::scalar::json::json_object_keys_udf())
            }
            "xpath" => Ok(Arc::new(ScalarUDF::from(Xpath::new()))),
            "spark_base64" | "base64" => Ok(Arc::new(ScalarUDF::from(Base64::new()))),
            "spark_bround" | "bround" => Ok(Arc::new(ScalarUDF::from(BRound::new()))),
            "spark_div" => Ok(Arc::new(ScalarUDF::from(Div::new()))),
            "spark_unbase64" | "unbase64" => Ok(Arc::new(ScalarUDF::from(Unbase64::new()))),
            "spark_aes_encrypt" | "aes_encrypt" => Ok(Arc::new(ScalarUDF::from(AESEncrypt::new()))),
            "spark_try_aes_encrypt" | "try_aes_encrypt" => {
                Ok(Arc::new(ScalarUDF::from(TryAESEncrypt::new())))
            }
            "spark_aes_decrypt" | "aes_decrypt" => Ok(Arc::new(ScalarUDF::from(AESDecrypt::new()))),
            "spark_try_aes_decrypt" | "try_aes_decrypt" => {
                Ok(Arc::new(ScalarUDF::from(TryAESDecrypt::new())))
            }
            "spark_to_binary" | "to_binary" => Ok(Arc::new(ScalarUDF::from(ToBinary::new()))),
            "spark_try_to_binary" | "try_to_binary" => {
                Ok(Arc::new(ScalarUDF::from(TryToBinary::new())))
            }
            "spark_bit_count" | "bit_count" => Ok(Arc::new(ScalarUDF::from(SparkBitCount::new()))),
            "spark_bit_get" | "bit_get" | "getbit" => {
                Ok(Arc::new(ScalarUDF::from(SparkBitGet::new())))
            }
            "spark_bitwise_not" | "bitwise_not" => {
                Ok(Arc::new(ScalarUDF::from(SparkBitwiseNot::new())))
            }
            "spark_conv" | "conv" => Ok(Arc::new(ScalarUDF::from(Conv::new()))),
            "spark_signum" | "signum" => Ok(Arc::new(ScalarUDF::from(Signum::new()))),
            "spark_last_day" | "last_day" => Ok(Arc::new(ScalarUDF::from(LastDay::new()))),
            "spark_luhn_check" | "luhn_check" => {
                Ok(Arc::new(ScalarUDF::from(SparkLuhnCheck::new())))
            }
            "negate_duration" => Ok(Arc::new(ScalarUDF::from(NegateDuration::new()))),
            "spark_make_dt_interval" | "make_dt_interval" => {
                Ok(Arc::new(ScalarUDF::from(SparkMakeDtInterval::new())))
            }
            "spark_make_interval" | "make_interval" | "try_make_interval" => {
                Ok(Arc::new(ScalarUDF::from(SparkMakeInterval::new())))
            }
            "spark_make_ym_interval" | "make_ym_interval" => {
                Ok(Arc::new(ScalarUDF::from(MakeYmInterval::new())))
            }
            "spark_make_time" | "make_time" => Ok(Arc::new(ScalarUDF::from(MakeTime::new()))),
            "spark_time_diff" | "time_diff" => Ok(Arc::new(ScalarUDF::from(TimeDiff::new()))),
            "spark_time_trunc" | "time_trunc" => Ok(Arc::new(ScalarUDF::from(TimeTrunc::new()))),
            "spark_mask" | "mask" => Ok(Arc::new(ScalarUDF::from(Mask::new()))),
            "spark_concat_ws" | "concat_ws" => Ok(Arc::new(ScalarUDF::from(ConcatWs::new()))),
            "spark_shuffle" | "shuffle" => Ok(Arc::new(ScalarUDF::from(Shuffle::new()))),
            "spark_encode" | "encode" => Ok(Arc::new(ScalarUDF::from(Encode::new()))),
            "spark_elt" | "elt" => Ok(Arc::new(ScalarUDF::from(SparkElt::new()))),
            "spark_decode" | "decode" => Ok(Arc::new(ScalarUDF::from(Decode::new()))),
            "spark_date_format" | "date_format" => {
                // Use UTC as default timezone when creating from name only
                Ok(Arc::new(ScalarUDF::from(DateFormat::new(Arc::from("UTC")))))
            }
            "spark_expm1" | "expm1" => Ok(Arc::new(ScalarUDF::from(SparkExpm1::new()))),
            "spark_sqrt" | "sqrt" => Ok(Arc::new(ScalarUDF::from(Sqrt::new()))),
            "with_metadata" => Ok(Arc::new(ScalarUDF::from(WithMetadataFunc::new()))),
            "spark_try_add" | "try_add" => Ok(Arc::new(ScalarUDF::from(TryAdd::new()))),
            "spark_try_divide" | "try_divide" => Ok(Arc::new(ScalarUDF::from(TryDiv::new()))),
            "spark_try_mod" | "try_mod" => Ok(Arc::new(ScalarUDF::from(TryMod::new()))),
            "spark_try_multiply" | "try_multiply" => Ok(Arc::new(ScalarUDF::from(TryMult::new()))),
            "spark_version" | "version" => Ok(Arc::new(ScalarUDF::from(Version::new()))),
            "spark_to_json" | "to_json" => Ok(Arc::new(ScalarUDF::from(ToJson::new("UTC".into())))),
            "spark_try_subtract" | "try_subtract" => {
                Ok(Arc::new(ScalarUDF::from(TrySubtract::new())))
            }
            "spark_uniform" | "uniform" => Ok(Arc::new(ScalarUDF::from(Uniform::new()))),
            "spark_width_bucket" | "width_bucket" => {
                Ok(Arc::new(ScalarUDF::from(SparkWidthBucket::new())))
            }
            "parse_url" => Ok(Arc::new(ScalarUDF::from(ParseUrl::new()))),
            "try_parse_url" | "spark_try_parse_url" => {
                Ok(Arc::new(ScalarUDF::from(TryParseUrl::new())))
            }
            "try_url_decode" => Ok(Arc::new(ScalarUDF::from(TryUrlDecode::new()))),
            "url_decode" => Ok(Arc::new(ScalarUDF::from(UrlDecode::new()))),
            "url_encode" => Ok(Arc::new(ScalarUDF::from(UrlEncode::new()))),
            "delta_decode_path" => Ok(Arc::new(ScalarUDF::from(DeltaDecodePath::default()))),
            "delta_path_key" => Ok(Arc::new(ScalarUDF::from(DeltaPathKey::default()))),
            _ => {
                if let Some(udf) = EpochConvert::from_name(name) {
                    return Ok(Arc::new(ScalarUDF::from(udf)));
                }
                plan_err!("could not find scalar function: {name}")
            }
        }
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        // TODO: Implement custom registry to avoid codec for built-in functions
        let node_inner = node.inner();
        let udf_kind: UdfKind = if (node.as_async().is_some()
            && sail_function::scalar::jev::JevKind::from_name(node.name()).is_some())
            || node_inner.is::<ArrayElement>()
            || node_inner.is::<CollectionElement>()
            || node_inner.is::<MapExplodeEntry>()
            || node_inner.is::<DeltaDecodePath>()
            || node_inner.is::<DeltaPathKey>()
            || node_inner.is::<MapExtract>()
            || node_inner.is::<ArrayItemWithPosition>()
            || node_inner.is::<ArrayStructField>()
            || node_inner.is::<ArrayMax>()
            || node_inner.is::<ArrayMin>()
            || node_inner.is::<ArrayIntersect>()
            || node_inner.is::<ArrayPosition>()
            || node_inner.is::<ArrayCompact>()
            || node_inner.is::<CastStringToInt32>()
            || node_inner.is::<HivePartitionValue>()
            || node_inner.is::<VectorCosineSimilarity>()
            || node_inner.is::<VectorInnerProduct>()
            || node_inner.is::<VectorL2Distance>()
            || node_inner.is::<VectorNorm>()
            || node_inner.is::<VectorNormalize>()
            || node_inner.is::<BitmapCount>()
            || node_inner.is::<CoalesceFunc>()
            || node_inner.is::<UpperFunc>()
            || node_inner.is::<LowerFunc>()
            || node_inner.is::<BTrimFunc>()
            || node_inner.is::<LtrimFunc>()
            || node_inner.is::<RtrimFunc>()
            || node_inner.is::<ReplaceFunc>()
            || node_inner.is::<NormalizeFloatKeys>()
            || node_inner.is::<SparkOrderKey>()
            || node_inner.is::<MixedNumeric>()
            || node_inner.is::<CorrelationCast>()
            || node_inner.is::<FormatStringFunc>()
            || node_inner.is::<GreatestFunc>()
            || node_inner.is::<LeastFunc>()
            || node_inner.is::<FormatNumber>()
            || node_inner.is::<Levenshtein>()
            || node_inner.is::<Randstr>()
            || node_inner.is::<Uuid>()
            || node_inner.is::<Soundex>()
            || node_inner.is::<ToBase32>()
            || node_inner.is::<FromBase32>()
            || node_inner.is::<JaroWinklerSimilarity>()
            || node_inner.is::<Quote>()
            || node_inner.is::<StAsBinary>()
            || node_inner.is::<StGeomFromWKB>()
            || node_inner.is::<StGeogFromWKB>()
            || node_inner.is::<MakeValidUtf8>()
            || node_inner.is::<SparkLengthFunc>()
            || node_inner.is::<BitLength>()
            || node_inner.is::<OctetLength>()
            || node_inner.is::<CanonicalizeMap>()
            || node_inner.is::<MapEntries>()
            || node_inner.is::<MapFromArrays>()
            || node_inner.is::<MapFromEntries>()
            || node_inner.is::<MultiExpr>()
            || node_inner.is::<NegateDuration>()
            || node_inner.is::<OverlayFunc>()
            || node_inner.is::<RepeatFunc>()
            || node_inner.is::<ParseUrl>()
            || node_inner.is::<RaiseError>()
            || node_inner.is::<ScalarSubqueryResult>()
            || node_inner.is::<Randn>()
            || node_inner.is::<Random>()
            || node_inner.is::<RandPoisson>()
            || node_inner.is::<RLike>()
            || node_inner.is::<RewriteLikePatternFunc>()
            || node_inner.is::<AESDecrypt>()
            || node_inner.is::<AESEncrypt>()
            || node_inner.is::<ArrayFromValues>()
            || node_inner.is::<Base64>()
            || node_inner.is::<SparkBitCount>()
            || node_inner.is::<SparkBitGet>()
            || node_inner.is::<SparkBitwiseNot>()
            || node_inner.is::<BRound>()
            || node_inner.is::<Concat>()
            || node_inner.is::<Conv>()
            || node_inner.is::<SparkCrc32>()
            || node_inner.is::<Decode>()
            || node_inner.is::<SparkElt>()
            || node_inner.is::<Encode>()
            || node_inner.is::<SparkExpm1>()
            || node_inner.is::<SparkHex>()
            || node_inner.is::<Div>()
            || node_inner.is::<CastToVariant>()
            || node_inner.is::<IsVariantNullUdf>()
            || node_inner.is::<VariantExplodeUdf>()
            || node_inner.is::<ToVariantObjectUdf>()
            || node_inner.is::<SchemaOfVariantUdf>()
            || node_inner.is::<LastDay>()
            || node_inner.is::<SparkLuhnCheck>()
            || node_inner.is::<SparkMakeDtInterval>()
            || node_inner.is::<SparkMakeInterval>()
            || node_inner.is::<MakeTime>()
            || node_inner.is::<TimeDiff>()
            || node_inner.is::<TimeTrunc>()
            || node_inner.is::<EpochConvert>()
            || node_inner.is::<MakeYmInterval>()
            || node_inner.is::<Mask>()
            || node_inner.is::<ConcatWs>()
            || node_inner.is::<Murmur3Hash>()
            || node_inner.is::<RegexpExtract>()
            || node_inner.is::<RegexpExtractAll>()
            || node_inner.is::<Reverse>()
            || node_inner.is::<Shuffle>()
            || node_inner.is::<SparkSha1>()
            || node_inner.is::<Signum>()
            || node_inner.is::<Sqrt>()
            || node_inner.is::<Sentences>()
            || node_inner.is::<Split>()
            || node_inner.is::<ToBinary>()
            || node_inner.is::<WithMetadataFunc>()
            || node_inner.is::<TryAdd>()
            || node_inner.is::<TryAESDecrypt>()
            || node_inner.is::<TryAESEncrypt>()
            || node_inner.is::<TryDiv>()
            || node_inner.is::<TryMod>()
            || node_inner.is::<TryMult>()
            || node_inner.is::<TryParseUrl>()
            || node_inner.is::<TrySubtract>()
            || node_inner.is::<TryToBinary>()
            || node_inner.is::<HllSketchEstimate>()
            || node_inner.is::<HllUnion>()
            || node_inner.is::<Hmac>()
            || node_inner.is::<InputFileBlockLengthFunc>()
            || node_inner.is::<InputFileBlockStartFunc>()
            || node_inner.is::<InputFileNameFunc>()
            || node_inner.is::<ThetaDifference>()
            || node_inner.is::<ThetaIntersection>()
            || node_inner.is::<ThetaSketchEstimate>()
            || node_inner.is::<ThetaUnion>()
            || node_inner.is::<Unbase64>()
            || node_inner.is::<Uniform>()
            || node_inner.is::<UnHex>()
            || node_inner.is::<Version>()
            || node_inner.is::<SparkWidthBucket>()
            || node_inner.is::<SparkXxhash64>()
            || node_inner.is::<TryUrlDecode>()
            || node_inner.is::<UrlDecode>()
            || node_inner.is::<UrlEncode>()
            || node_inner.is::<Xpath>()
            || node_inner.is::<JsonAsText>()
            || node_inner.is::<JsonLength>()
            || node_inner.is::<JsonObjectKeys>()
            || node_inner.is::<JsonTuple>()
        {
            UdfKind::Standard(r#gen::StandardUdf {})
        } else if let Some(func) = node_inner.downcast_ref::<map_from::MapFromArrays>() {
            UdfKind::SparkMapFromArrays(r#gen::SparkMapFromArraysUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<map_from::MapFromEntries>() {
            UdfKind::SparkMapFromEntries(r#gen::SparkMapFromEntriesUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<StrToMap>() {
            UdfKind::StrToMap(r#gen::StrToMapUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PySparkUDF>() {
            let kind = self.try_encode_pyspark_udf_kind(func.kind())?;
            let input_types = func
                .input_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let output_type = self.try_encode_data_type(func.output_type())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            UdfKind::PySpark(r#gen::PySparkUdf {
                kind,
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                deterministic: func.deterministic(),
                input_types,
                output_type,
                config: Some(config),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PySparkCoGroupMapUDF>() {
            let left_types = func
                .left_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let right_types = func
                .right_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let output_type = self.try_encode_data_type(func.output_type())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            UdfKind::PySparkCoGroupMap(r#gen::PySparkCoGroupMapUdf {
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                deterministic: func.deterministic(),
                left_types,
                left_names: func.left_names().to_vec(),
                right_types,
                right_names: func.right_names().to_vec(),
                output_type,
                is_pandas: func.is_pandas(),
                config: Some(config),
            })
        } else if let Some(func) = node.inner().downcast_ref::<DropStructField>() {
            let field_names = func.field_names().to_vec();
            UdfKind::DropStructField(r#gen::DropStructFieldUdf { field_names })
        } else if let Some(_func) = node.inner().downcast_ref::<Explode>() {
            let name = node.name().to_string();
            UdfKind::Explode(r#gen::ExplodeUdf { name })
        } else if let Some(_func) = node.inner().downcast_ref::<XpathTyped>() {
            let name = node.name().to_string();
            UdfKind::XpathTyped(r#gen::XpathTypedUdf { name })
        } else if let Some(func) = node.inner().downcast_ref::<VariantToJsonUdf>() {
            let session_timezone = func.timezone().to_string();
            UdfKind::VariantToJson(r#gen::SparkToJsonUdf {
                session_timezone,
                ignore_null_fields: None,
            })
        } else if let Some(func) = node.inner().downcast_ref::<ToJson>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToJson(r#gen::SparkToJsonUdf {
                session_timezone,
                ignore_null_fields: Some(func.ignore_null_fields()),
            })
        } else if let Some(func) = node.inner().downcast_ref::<ToXml>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToXml(r#gen::SparkToXmlUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<SchemaOfXml>() {
            UdfKind::SparkSchemaOfXml(r#gen::SparkSchemaOfXmlUdf {
                case_sensitive: func.case_sensitive(),
                timestamp_ntz: func.timestamp_ntz(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<FromXml>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromXml(r#gen::SparkFromXmlUdf {
                session_timezone,
                default_timestamp_ntz: func.default_timestamp_ntz(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<UnixTimestamp>() {
            let session_timezone = func.session_timezone().to_string();
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkUnixTimestamp(r#gen::SparkUnixTimestampUdf {
                session_timezone,
                ansi_mode,
            })
        } else if let Some(func) = node.inner().downcast_ref::<Sequence>() {
            let session_timezone = func.session_timezone().to_string();
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkSequence(r#gen::SparkSequenceUdf {
                session_timezone,
                ansi_mode,
            })
        } else if let Some(func) = node.inner().downcast_ref::<FloatToDecimal>() {
            UdfKind::SparkFloatToDecimal(r#gen::SparkFloatToDecimalUdf {
                precision: u32::from(func.precision()),
                scale: i32::from(func.scale()),
                null_on_overflow: func.null_on_overflow(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<DateFormat>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: Some(func.session_timezone().to_owned()),
                ansi_mode: None,
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<MakeDate>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: None,
                ansi_mode: Some(func.ansi_mode()),
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<MakeTimestamp>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: func.timezone().map(str::to_owned),
                ansi_mode: Some(func.ansi_mode()),
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<StructFromFields>() {
            let field_names = func.field_names().to_vec();
            UdfKind::StructFunction(r#gen::StructFunctionUdf { field_names })
        } else if let Some(func) = node.inner().downcast_ref::<ArraysZip>() {
            let field_names = func.field_names().to_vec();
            UdfKind::ArraysZip(r#gen::ArraysZipUdf { field_names })
        } else if let Some(func) = node.inner().downcast_ref::<UpdateStructField>() {
            let field_names = func.field_names().to_vec();
            UdfKind::UpdateStructField(r#gen::UpdateStructFieldUdf { field_names })
        } else if let Some(func) = node_inner.downcast_ref::<SparkCast>() {
            UdfKind::SparkCast(r#gen::SparkCastUdf {
                target_field: try_encode_field_ref(func.target_field())?,
                timezone: func.timezone().map(str::to_owned),
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
                uses_query_start: func.uses_query_start(),
                strict: func.is_strict_cast(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<SparkClock>() {
            let (kind, time_unit, precision, day_offset, is_ltz, tod_micros, embedded_tz) =
                match func.kind() {
                    ClockKind::CurrentTimeZone => (
                        r#gen::ClockKind::CurrentTimeZone,
                        None,
                        0,
                        0,
                        false,
                        0,
                        None,
                    ),
                    ClockKind::CurrentTimestamp { time_unit } => {
                        let tu = gen_datafusion_common::TimeUnit::from(time_unit);
                        (
                            r#gen::ClockKind::CurrentTimestamp,
                            Some(tu as i32),
                            0,
                            0,
                            false,
                            0,
                            None,
                        )
                    }
                    ClockKind::CurrentDate { day_offset } => (
                        r#gen::ClockKind::CurrentDate,
                        None,
                        0,
                        i32::from(*day_offset),
                        false,
                        0,
                        None,
                    ),
                    ClockKind::CurrentTime { precision } => (
                        r#gen::ClockKind::CurrentTime,
                        None,
                        u32::from(*precision),
                        0,
                        false,
                        0,
                        None,
                    ),
                    ClockKind::LocalTimestamp { precision } => (
                        r#gen::ClockKind::LocalTimestamp,
                        None,
                        u32::from(*precision),
                        0,
                        false,
                        0,
                        None,
                    ),
                    ClockKind::LocalDateMidnight { day_offset, is_ltz } => (
                        r#gen::ClockKind::LocalDateMidnight,
                        None,
                        0,
                        i32::from(*day_offset),
                        *is_ltz,
                        0,
                        None,
                    ),
                    ClockKind::LocalTimeToday {
                        tod_micros,
                        embedded_tz,
                    } => (
                        r#gen::ClockKind::LocalTimeToday,
                        None,
                        0,
                        0,
                        false,
                        *tod_micros,
                        embedded_tz.as_deref().map(str::to_owned),
                    ),
                };
            UdfKind::SparkClock(r#gen::SparkClockUdf {
                kind: kind as i32,
                timezone: func.session_timezone().map(str::to_owned),
                time_unit,
                precision,
                day_offset,
                is_ltz,
                tod_micros,
                embedded_tz,
            })
        } else if let Some(func) = node_inner.downcast_ref::<Timestamp>() {
            let kind = if func.is_ltz() {
                r#gen::FormattedParseKind::TimestampLtz
            } else {
                r#gen::FormattedParseKind::TimestampNtz
            };
            UdfKind::SparkFormattedParse(r#gen::SparkFormattedParseUdf {
                kind: kind as i32,
                timezone: func.timezone().map(str::to_owned),
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<Date>() {
            UdfKind::SparkFormattedParse(r#gen::SparkFormattedParseUdf {
                kind: r#gen::FormattedParseKind::Date as i32,
                timezone: func.timezone().map(str::to_owned),
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<Time>() {
            UdfKind::SparkFormattedParse(r#gen::SparkFormattedParseUdf {
                kind: r#gen::FormattedParseKind::Time as i32,
                timezone: None,
                ansi_mode: false,
                is_try: func.is_try(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<TimeAddInterval>() {
            UdfKind::SparkTimeAddInterval(r#gen::SparkTimeAddIntervalUdf {
                is_subtract: func.is_subtract(),
                is_try: func.is_try(),
                target_precision: u32::from(func.target_precision()),
            })
        } else if let Some(func) = node.inner().downcast_ref::<FromUnixTime>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: Some(func.session_timezone().to_string()),
                ansi_mode: None,
                nullable: true,
            })
        } else if let Some(func) = node.inner().downcast_ref::<DateTrunc>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: func.timezone().map(str::to_owned),
                ansi_mode: None,
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<DatePart>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: func.timezone().map(str::to_owned),
                ansi_mode: None,
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<TimestampDiff>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: Some(func.session_timezone().to_owned()),
                ansi_mode: None,
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<MonthsBetween>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: Some(func.session_timezone().to_owned()),
                ansi_mode: Some(func.ansi_mode()),
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<DateAddInterval>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: Some(func.session_timezone().to_owned()),
                ansi_mode: Some(func.ansi_mode()),
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<TimestampAddInterval>() {
            UdfKind::SparkContext(r#gen::SparkContextUdf {
                timezone: func.timezone().map(str::to_owned),
                ansi_mode: Some(func.ansi_mode()),
                nullable: false,
            })
        } else if let Some(func) = node.inner().downcast_ref::<VariantGet>() {
            let safe = func.safe();
            let timezone = Some(func.timezone().to_owned());
            UdfKind::SparkVariantGet(r#gen::SparkVariantGetUdf {
                safe,
                timezone,
                default_timestamp_ntz: func.default_timestamp_ntz(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<ParseJson>() {
            let safe = func.safe();
            UdfKind::SparkParseJson(r#gen::SparkParseJsonUdf { safe })
        } else if let Some(func) = node.inner().downcast_ref::<FromCSV>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromCsv(r#gen::SparkFromCsvUdf {
                session_timezone,
                default_timestamp_ntz: func.default_timestamp_ntz(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<ToCsv>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToCsv(r#gen::SparkToCsvUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<FromJson>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromJson(r#gen::SparkFromJsonUdf {
                session_timezone,
                default_timestamp_ntz: func.default_timestamp_ntz(),
            })
        } else if let Some(timestamp_ntz) = node_inner
            .downcast_ref::<SchemaOfCsv>()
            .map(SchemaOfCsv::timestamp_ntz)
            .or_else(|| {
                node_inner
                    .downcast_ref::<SchemaOfJson>()
                    .map(SchemaOfJson::timestamp_ntz)
            })
        {
            UdfKind::SparkSchemaOfTemporal(r#gen::SparkSchemaOfTemporalUdf { timestamp_ntz })
        } else if let Some(func) = node.inner().downcast_ref::<NextDay>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkNextDay(r#gen::SparkNextDayUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<WindowBuckets>() {
            UdfKind::SparkWindowBuckets(r#gen::SparkWindowBucketsUdf {
                window_duration: func.window_duration(),
                slide_duration: func.slide_duration(),
                start_time: func.start_time(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<ToNumber>() {
            let safe = func.safe();
            UdfKind::SparkToNumber(r#gen::SparkToNumberUdf { safe })
        } else if let Some(func) = node.inner().downcast_ref::<ToChar>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkToChar(r#gen::SparkToCharUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Abs>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkAbs(r#gen::SparkAbsUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Bin>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkBin(r#gen::SparkBinUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Pmod>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkPmod(r#gen::SparkPmodUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Negative>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkNegative(r#gen::SparkNegativeUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Ceil>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkCeil(r#gen::SparkCeilUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Floor>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkFloor(r#gen::SparkFloorUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<ConvertTz>() {
            UdfKind::ConvertTz(r#gen::ConvertTzUdf {
                output_ltz: func.output_ltz(),
            })
        } else if let Some(func) = node
            .inner()
            .downcast_ref::<sail_common_datafusion::uuid::UuidCast>()
        {
            UdfKind::UuidCast(r#gen::UuidCastUdf {
                target: try_encode_field_ref(func.target())?,
                safe: func.safe(),
            })
        } else if let Some(func) =
            node.inner()
                .downcast_ref::<sail_common_datafusion::udf::MetadataPreservingScalarUdf>()
        {
            use sail_common_datafusion::udf::MetadataShape;
            let mut inner_buf = Vec::new();
            self.try_encode_udf(func.inner_udf(), &mut inner_buf)?;
            let shape = match func.shape() {
                MetadataShape::DirectAll => r#gen::MetadataPreservingShape::DirectAll,
                MetadataShape::DirectFirst => r#gen::MetadataPreservingShape::DirectFirst,
                MetadataShape::ListElemExtract => r#gen::MetadataPreservingShape::ListElemExtract,
                MetadataShape::ListPreserveFirst => {
                    r#gen::MetadataPreservingShape::ListPreserveFirst
                }
                MetadataShape::ListAppendElem => r#gen::MetadataPreservingShape::ListAppendElem,
                MetadataShape::ListPrependElem => r#gen::MetadataPreservingShape::ListPrependElem,
                MetadataShape::ListWrapFirstElem => {
                    r#gen::MetadataPreservingShape::ListWrapFirstElem
                }
                MetadataShape::ListMergeAll => r#gen::MetadataPreservingShape::ListMergeAll,
                MetadataShape::FlattenList => r#gen::MetadataPreservingShape::FlattenList,
                MetadataShape::MapKeys => r#gen::MetadataPreservingShape::MapKeys,
                MetadataShape::MapValues => r#gen::MetadataPreservingShape::MapValues,
            } as i32;
            UdfKind::MetadataPreserving(r#gen::MetadataPreservingUdf {
                inner_name: func.inner_udf().name().to_string(),
                inner_buf,
                shape,
            })
        } else if let Some(func) = node
            .inner()
            .downcast_ref::<sail_common_datafusion::udf::PreserveTypeMetadataUdf>()
        {
            UdfKind::PreserveTypeMetadata(r#gen::PreserveTypeMetadataUdf {
                metadata: func
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<StructRename>() {
            let target_type = self.try_encode_data_type(func.target_type())?;
            UdfKind::SparkStructRename(r#gen::SparkStructRenameUdf { target_type })
        } else {
            return Ok(());
        };
        let node = ExtendedScalarUdf {
            udf_kind: Some(udf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udf: {e}"))
    }

    fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
        // Driver-local tasks do not register default aggregate functions.
        if buf.is_empty() {
            static DEFAULT_FUNCTIONS: LazyLock<HashMap<String, Arc<AggregateUDF>>> =
                LazyLock::new(|| {
                    let mut functions = HashMap::new();
                    for udaf in SessionStateDefaults::default_aggregate_functions() {
                        for name in std::iter::once(udaf.name())
                            .chain(udaf.aliases().iter().map(String::as_str))
                        {
                            functions.insert(name.to_string(), Arc::clone(&udaf));
                        }
                    }
                    functions
                });
            if let Some(udaf) = DEFAULT_FUNCTIONS.get(name) {
                return Ok(Arc::clone(udaf));
            }
        }
        let udaf = ExtendedAggregateUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udaf: {e}"))?;
        let ExtendedAggregateUdf { udaf_kind } = udaf;
        match udaf_kind {
            Some(UdafKind::Standard(r#gen::StandardUdaf {})) => match name {
                "avg" => Ok(Arc::new(AggregateUDF::from(Avg::new()))),
                "bit_and" => Ok(Arc::new(AggregateUDF::from(BitwiseOperation::new(
                    BitwiseOperationType::And,
                )))),
                "bit_or" => Ok(Arc::new(AggregateUDF::from(BitwiseOperation::new(
                    BitwiseOperationType::Or,
                )))),
                "bit_xor" => Ok(Arc::new(AggregateUDF::from(BitwiseOperation::new(
                    BitwiseOperationType::Xor,
                )))),
                "bitmap_and_agg" => Ok(Arc::new(AggregateUDF::from(BitmapAndAgg::new()))),
                "bitmap_construct_agg" => {
                    Ok(Arc::new(AggregateUDF::from(BitmapConstructAgg::new())))
                }
                "bitmap_or_agg" => Ok(Arc::new(AggregateUDF::from(BitmapOrAgg::new()))),
                "bool_and" => Ok(Arc::new(AggregateUDF::from(BoolAnd::new()))),
                "bool_or" => Ok(Arc::new(AggregateUDF::from(BoolOr::new()))),
                "count_min_sketch" => Ok(Arc::new(AggregateUDF::from(CountMinSketch::new()))),
                "grouping_id" => Ok(Arc::new(AggregateUDF::from(GroupingId::new()))),
                "histogram_numeric" => Ok(Arc::new(AggregateUDF::from(HistogramNumeric::new()))),
                "hll_sketch_agg" => Ok(Arc::new(AggregateUDF::from(HllSketchAgg::new()))),
                "hll_union_agg" => Ok(Arc::new(AggregateUDF::from(HllUnionAgg::new()))),
                "kurtosis" => Ok(Arc::new(AggregateUDF::from(Kurtosis::new()))),
                "max" => Ok(Arc::new(AggregateUDF::from(Max::new()))),
                "min" => Ok(Arc::new(AggregateUDF::from(Min::new()))),
                "max_by" => Ok(Arc::new(AggregateUDF::from(MaxBy::new()))),
                "min_by" => Ok(Arc::new(AggregateUDF::from(MinBy::new()))),
                "mode" => Ok(Arc::new(AggregateUDF::from(Mode::new()))),
                "percentile" => Ok(Arc::new(AggregateUDF::from(Percentile::new()))),
                "percentile_approx" | "approx_percentile" => {
                    Ok(Arc::new(AggregateUDF::from(ApproxPercentileCont::new())))
                }
                "product" => Ok(Arc::new(AggregateUDF::from(Product::new()))),
                "regr_avgx" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::AvgX,
                    "regr_avgx",
                )))),
                "regr_avgy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::AvgY,
                    "regr_avgy",
                )))),
                "regr_count" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Count,
                    "regr_count",
                )))),
                "regr_intercept" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Intercept,
                    "regr_intercept",
                )))),
                "regr_r2" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::R2,
                    "regr_r2",
                )))),
                "regr_slope" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Slope,
                    "regr_slope",
                )))),
                "regr_sxx" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Sxx,
                    "regr_sxx",
                )))),
                "regr_sxy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Sxy,
                    "regr_sxy",
                )))),
                "regr_syy" => Ok(Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Syy,
                    "regr_syy",
                )))),
                "schema_of_variant_agg" => {
                    Ok(Arc::new(AggregateUDF::from(SchemaOfVariantAgg::new())))
                }
                "skewness" => Ok(Arc::new(AggregateUDF::from(SkewnessFunc::new()))),
                "theta_intersection_agg" => {
                    Ok(Arc::new(AggregateUDF::from(ThetaIntersectionAgg::new())))
                }
                "theta_sketch_agg" => Ok(Arc::new(AggregateUDF::from(ThetaSketchAgg::new()))),
                "theta_union_agg" => Ok(Arc::new(AggregateUDF::from(ThetaUnionAgg::new()))),
                "try_avg" => Ok(Arc::new(AggregateUDF::from(TryAvg::new()))),
                "try_sum" => Ok(Arc::new(AggregateUDF::from(SparkTrySum::new()))),
                "vector_avg" => Ok(Arc::new(AggregateUDF::from(VectorAvg::new()))),
                "vector_sum" => Ok(Arc::new(AggregateUDF::from(VectorSum::new()))),
                _ => plan_err!("Could not find Aggregate Function: {name}"),
            },
            Some(UdafKind::PySparkGroupAgg(r#gen::PySparkGroupAggUdaf {
                name,
                payload,
                deterministic,
                input_names,
                input_types,
                output_type,
                config,
                kind,
                actual_arg_count,
                mode,
            })) => {
                let input_types = input_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let output_type = self.try_decode_data_type(&output_type)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(&config)?,
                    None => return plan_err!("missing config for PySparkGroupAggUDF"),
                };
                let kind = self.try_decode_pyspark_group_agg_kind(kind)?;
                let mode = match r#gen::PySparkAggregateMode::try_from(mode)
                    .map_err(|e| plan_datafusion_err!("invalid Python aggregate mode: {e}"))?
                {
                    r#gen::PySparkAggregateMode::Grouped => PySparkAggregateMode::Grouped,
                    r#gen::PySparkAggregateMode::Window => PySparkAggregateMode::Window,
                };
                let actual_arg_count = actual_arg_count
                    .map(|c| c as usize)
                    .unwrap_or(input_types.len()); // backward compat: all inputs are real
                let udaf = PySparkGroupAggregateUDF::new(
                    kind,
                    mode,
                    name,
                    payload,
                    deterministic,
                    input_names,
                    input_types,
                    output_type,
                    Arc::new(config),
                    actual_arg_count,
                );
                Ok(Arc::new(AggregateUDF::from(udaf)))
            }
            Some(UdafKind::PySparkGroupMap(r#gen::PySparkGroupMapUdaf {
                name,
                payload,
                deterministic,
                input_names,
                input_types,
                output_type,
                is_pandas,
                config,
                is_iter,
            })) => {
                let input_types = input_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let output_type = self.try_decode_data_type(&output_type)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(&config)?,
                    None => return plan_err!("missing config for PySparkGroupMapUDF"),
                };
                let udaf = PySparkGroupMapUDF::new(
                    name,
                    payload,
                    deterministic,
                    input_names,
                    input_types,
                    output_type,
                    PySparkGroupMapMode { is_pandas, is_iter },
                    Arc::new(config),
                );
                Ok(Arc::new(AggregateUDF::from(udaf)))
            }
            Some(UdafKind::PySparkBatchCollector(r#gen::PySparkBatchCollectorUdaf {
                input_types,
                input_names,
            })) => {
                let input_types = input_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let udaf = PySparkBatchCollectorUDF::new(input_types, input_names);
                Ok(Arc::new(AggregateUDF::from(udaf)))
            }
            Some(UdafKind::PercentileDisc(r#gen::PercentileDiscUdaf { ansi_mode })) => {
                Ok(Arc::new(AggregateUDF::from(PercentileDisc::new(ansi_mode))))
            }
            Some(UdafKind::ArrayAgg(r#gen::ArrayAggUdaf {
                is_input_pre_ordered,
                is_reversed,
            })) => Ok(Arc::new(AggregateUDF::from(
                ArrayAgg::new(is_input_pre_ordered).with_reversed(is_reversed),
            ))),
            Some(UdafKind::FirstValue(r#gen::FirstValueUdaf {
                is_input_pre_ordered,
            })) => Ok(Arc::new(AggregateUDF::from(
                FirstValue::with_input_pre_ordered(is_input_pre_ordered),
            ))),
            Some(UdafKind::LastValue(r#gen::LastValueUdaf {
                is_input_pre_ordered,
            })) => Ok(Arc::new(AggregateUDF::from(
                LastValue::with_input_pre_ordered(is_input_pre_ordered),
            ))),
            Some(UdafKind::CountMinSketch(r#gen::CountMinSketchUdaf {
                eps,
                confidence,
                seed,
            })) => match (eps, confidence, seed) {
                (Some(eps), Some(confidence), Some(seed)) => {
                    CountMinSketch::validate_config(eps, confidence)?;
                    Ok(Arc::new(AggregateUDF::from(CountMinSketch::with_config(
                        eps, confidence, seed,
                    ))))
                }
                (None, None, None) => Ok(Arc::new(AggregateUDF::from(CountMinSketch::new()))),
                _ => plan_err!("CountMinSketchUdaf must specify either all config fields or none"),
            },
            Some(UdafKind::HllSketchAgg(r#gen::HllSketchAggUdaf { lg_config_k })) => {
                let udaf = match lg_config_k {
                    Some(value) => {
                        let value = i32::try_from(value).map_err(|_| {
                            plan_datafusion_err!(
                                "invalid lg_config_k for HllSketchAggUdaf: {value}"
                            )
                        })?;
                        HllSketchAgg::with_lg_config_k(HllSketchAgg::validate_lg_config_k(value)?)
                    }
                    None => HllSketchAgg::new(),
                };
                Ok(Arc::new(AggregateUDF::from(udaf)))
            }
            Some(UdafKind::Filtered(r#gen::FilteredUdaf {
                inner_name,
                inner_definition,
            })) => {
                let inner = self.try_decode_udaf(&inner_name, &inner_definition)?;
                Ok(sail_common_datafusion::filtered_udaf::FilteredAggregateUDF::wrap(inner))
            }
            None => plan_err!("ExtendedAggregateUdf: no UDF found for {name}"),
        }
    }

    fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> Result<()> {
        let udaf_kind = if let Some(filtered) =
            node.inner()
                .downcast_ref::<sail_common_datafusion::filtered_udaf::FilteredAggregateUDF>()
        {
            let mut inner_definition = Vec::new();
            self.try_encode_udaf(filtered.inner(), &mut inner_definition)?;
            UdafKind::Filtered(r#gen::FilteredUdaf {
                inner_name: filtered.inner().name().to_string(),
                inner_definition,
            })
        } else if node.inner().is::<Max>()
            || node.inner().is::<Min>()
            || node.inner().is::<Avg>()
            || node.inner().is::<BitwiseOperation>()
            || node.inner().is::<BitmapAndAgg>()
            || node.inner().is::<BitmapConstructAgg>()
            || node.inner().is::<BitmapOrAgg>()
            || node.inner().is::<BoolAnd>()
            || node.inner().is::<BoolOr>()
            || node.inner().is::<GroupingId>()
            || node.inner().is::<HistogramNumeric>()
            || node.inner().is::<HllUnionAgg>()
            || node.inner().is::<Kurtosis>()
            || node.inner().is::<MaxBy>()
            || node.inner().is::<MinBy>()
            || node.inner().is::<Mode>()
            || node.inner().is::<Percentile>()
            || node.inner().is::<ApproxPercentileCont>()
            || node.inner().is::<Product>()
            || node.inner().is::<Regr>()
            || node.inner().is::<SchemaOfVariantAgg>()
            || node.inner().is::<SkewnessFunc>()
            || node.inner().is::<ThetaIntersectionAgg>()
            || node.inner().is::<ThetaSketchAgg>()
            || node.inner().is::<ThetaUnionAgg>()
            || node.inner().is::<TryAvg>()
            || node.inner().is::<SparkTrySum>()
            || node.inner().is::<VectorAvg>()
            || node.inner().is::<VectorSum>()
        {
            UdafKind::Standard(r#gen::StandardUdaf {})
        } else if let Some(func) = node.inner().downcast_ref::<PySparkGroupAggregateUDF>() {
            let input_types = func
                .input_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let output_type = self.try_encode_data_type(func.output_type())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            let kind = self.try_encode_pyspark_group_agg_kind(func.kind())?;
            let mode = match func.mode() {
                PySparkAggregateMode::Grouped => r#gen::PySparkAggregateMode::Grouped,
                PySparkAggregateMode::Window => r#gen::PySparkAggregateMode::Window,
            };
            UdafKind::PySparkGroupAgg(r#gen::PySparkGroupAggUdaf {
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                deterministic: func.deterministic(),
                input_names: func.input_names().to_vec(),
                input_types,
                output_type,
                config: Some(config),
                kind,
                actual_arg_count: Some(func.actual_arg_count() as u64),
                mode: mode as i32,
            })
        } else if let Some(func) = node.inner().downcast_ref::<PySparkGroupMapUDF>() {
            let input_types = func
                .input_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let output_type = self.try_encode_data_type(func.output_type())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            UdafKind::PySparkGroupMap(r#gen::PySparkGroupMapUdaf {
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                deterministic: func.deterministic(),
                input_names: func.input_names().to_vec(),
                input_types,
                output_type,
                is_pandas: func.is_pandas(),
                is_iter: func.is_iter(),
                config: Some(config),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PySparkBatchCollectorUDF>() {
            let input_types = func
                .input_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            UdafKind::PySparkBatchCollector(r#gen::PySparkBatchCollectorUdaf {
                input_types,
                input_names: func.input_names().to_vec(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PercentileDisc>() {
            UdafKind::PercentileDisc(r#gen::PercentileDiscUdaf {
                ansi_mode: func.ansi_mode(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<ArrayAgg>() {
            UdafKind::ArrayAgg(r#gen::ArrayAggUdaf {
                is_input_pre_ordered: func.is_input_pre_ordered(),
                is_reversed: func.is_reversed(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<FirstValue>() {
            UdafKind::FirstValue(r#gen::FirstValueUdaf {
                is_input_pre_ordered: func.is_input_pre_ordered(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<LastValue>() {
            UdafKind::LastValue(r#gen::LastValueUdaf {
                is_input_pre_ordered: func.is_input_pre_ordered(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<CountMinSketch>() {
            let (eps, confidence, seed) = match func.config() {
                Some(config) => (
                    Some(config.eps()),
                    Some(config.confidence()),
                    Some(config.seed()),
                ),
                None => (None, None, None),
            };
            UdafKind::CountMinSketch(r#gen::CountMinSketchUdaf {
                eps,
                confidence,
                seed,
            })
        } else if let Some(func) = node.inner().downcast_ref::<HllSketchAgg>() {
            UdafKind::HllSketchAgg(r#gen::HllSketchAggUdaf {
                lg_config_k: func.lg_config_k().map(u32::from),
            })
        } else {
            return Ok(());
        };
        let node = ExtendedAggregateUdf {
            udaf_kind: Some(udaf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udaf: {e}"))
    }

    fn try_decode_udwf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
        self.decode_udwf_with_codec(self, name, buf)
    }

    fn try_encode_udwf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
        let udwf_kind = if let Some(func) = node.inner().downcast_ref::<FirstLastValue>() {
            let mode = match func.kind() {
                FirstLastValueKind::First => r#gen::FirstLastValueMode::First,
                FirstLastValueKind::Last => r#gen::FirstLastValueMode::Last,
                FirstLastValueKind::Nth => r#gen::FirstLastValueMode::Nth,
                FirstLastValueKind::NthReversed => r#gen::FirstLastValueMode::NthReversed,
            } as i32;
            UdwfKind::SparkFirstLastValue(r#gen::SparkFirstLastValueUdwf {
                first: matches!(func.kind(), FirstLastValueKind::First),
                ignore_nulls: func.ignore_nulls(),
                mode,
            })
        } else if let Some(func) = node.inner().downcast_ref::<SparkTemporalRangeUdwf>() {
            let cfg = func.config();
            let (inner_is_udwf, inner_name, inner_definition, distinct) = match &cfg.inner {
                TemporalRangeInner::Aggregate { udaf, distinct } => {
                    let mut inner_buf = Vec::new();
                    self.try_encode_udaf(udaf, &mut inner_buf)?;
                    (false, udaf.name().to_string(), inner_buf, *distinct)
                }
                TemporalRangeInner::WindowUdf { udwf } => {
                    let mut inner_buf = Vec::new();
                    self.try_encode_udwf(udwf, &mut inner_buf)?;
                    (true, udwf.name().to_string(), inner_buf, false)
                }
            };
            let inner_arg_count = u32::try_from(cfg.inner_arg_count).map_err(|_| {
                plan_datafusion_err!(
                    "SparkTemporalRangeUdwf inner_arg_count {} does not fit in u32",
                    cfg.inner_arg_count
                )
            })?;
            UdwfKind::SparkTemporalRange(r#gen::SparkTemporalRangeUdwf {
                inner_is_udwf,
                inner_name,
                inner_definition,
                distinct,
                start_bound: Self::encode_range_bound_mode(cfg.start_bound),
                end_bound: Self::encode_range_bound_mode(cfg.end_bound),
                sort_options: Some(r#gen::SortOptions {
                    descending: cfg.sort_options.descending,
                    nulls_first: cfg.sort_options.nulls_first,
                }),
                inner_arg_count,
                has_filter: cfg.has_filter,
                ignore_nulls: cfg.ignore_nulls,
            })
        } else if node.inner().is::<Ntile>()
            || node.inner().is::<CumeDist>()
            // Rank::new accepts custom names. Matching every Rank by type would bypass
            // the function registry and send unknown names to the built-in decoder.
            // Keep rank, dense_rank, and percent_rank covered by the name checks below.
            // || node.inner().is::<Rank>()
            // NthValue implements first_value, last_value, and nth_value.
            || node.inner().is::<NthValue>()
            // WindowShift implements lag and lead.
            || node.inner().is::<WindowShift>()
            || node.inner().is::<RowNumber>()
            || matches!(
            // Keep name matching as a fallback if upstream splits these into separate implementations.
            node.name(),
            "cume_dist"
                | "dense_rank"
                | "first"
                | "first_value"
                | "lag"
                | "last"
                | "last_value"
                | "lead"
                | "nth_value"
                | "rank"
                | "row_number"
                | "percent_rank"
        ) {
            UdwfKind::Standard(r#gen::StandardUdwf {})
        } else {
            return Ok(());
        };
        let node = ExtendedWindowUdf {
            udwf_kind: Some(udwf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udwf: {e}"))
    }

    fn try_decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
        _ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let node = ExtendedPhysicalExprNode::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode physical expr: {e}"))?;
        let expr_kind = node
            .expr_kind
            .ok_or_else(|| plan_datafusion_err!("missing physical expr node"))?;
        match expr_kind {
            ExprKind::SchemaEvolutionDefault(node) => {
                if !inputs.is_empty() {
                    return plan_err!("SchemaEvolutionDefaultExpr has no inputs");
                }
                Ok(Arc::new(SchemaEvolutionDefaultExpr::try_new(
                    try_decode_field_ref(&node.field)?,
                )?))
            }
            ExprKind::SchemaEvolutionCast(node) => {
                let (input, input_field, target_field, matching, cast_mode) = self
                    .try_decode_cast_column_expr(&node, inputs, "SchemaEvolutionCastColumnExpr")?;
                let cast = SchemaEvolutionCastColumnExpr::from_parts(
                    input,
                    input_field,
                    target_field,
                    None,
                    matching,
                    cast_mode,
                );
                Ok(Arc::new(cast))
            }
            // Lambdas are handled in converter.rs, but we leave it here for defensive programming.
            ExprKind::Lambda(node) => {
                if inputs.len() != 1 {
                    return plan_err!("LambdaExpr expects exactly one input, got {}", inputs.len());
                }
                Ok(Arc::new(LambdaExpr::try_new(
                    node.params,
                    Arc::clone(&inputs[0]),
                )?))
            }
            ExprKind::LambdaVariable(node) => {
                let field = try_decode_field_ref(&node.field)?;
                let index = usize::try_from(node.index).map_err(|_| {
                    plan_datafusion_err!(
                        "LambdaVariable index {} does not fit in usize",
                        node.index
                    )
                })?;
                Ok(Arc::new(LambdaVariable::new(index, field)))
            }
            ExprKind::IcebergZorder(node) => Ok(Arc::new(IcebergZOrderExpr::try_new(
                inputs.to_vec(),
                node.var_length,
                node.max_output_size,
            )?)),
            ExprKind::IcebergPartitionTransform(node) => {
                if inputs.len() != 1 {
                    return plan_err!(
                        "IcebergPartitionTransformExpr expects exactly one input, got {}",
                        inputs.len()
                    );
                }
                let transform = node
                    .transform
                    .parse::<IcebergTransform>()
                    .map_err(|error| {
                        plan_datafusion_err!(
                            "failed to decode Iceberg partition transform: {error}"
                        )
                    })?;
                if transform == IcebergTransform::Unknown {
                    return plan_err!(
                        "unsupported Iceberg partition transform: {}",
                        node.transform
                    );
                }
                Ok(Arc::new(IcebergPartitionTransformExpr::new(
                    Arc::clone(&inputs[0]),
                    transform,
                )))
            }
            ExprKind::HilbertKey(node) => {
                if !inputs.is_empty() {
                    return plan_err!("HilbertKeyExpr has no inputs, got {}", inputs.len());
                }
                let mut column_paths = Vec::with_capacity(node.column_paths.len());
                let mut string_boundaries = Vec::with_capacity(node.column_paths.len());
                for p in node.column_paths {
                    column_paths.push(p.segments);
                    string_boundaries.push(p.string_boundaries);
                }
                Ok(Arc::new(
                    sail_delta_lake::clustering::hilbert::HilbertKeyExpr::try_new_with_boundaries(
                        column_paths,
                        string_boundaries,
                    )?,
                ))
            }
            ExprKind::ZorderKey(node) => {
                if !inputs.is_empty() {
                    return plan_err!("ZOrderKeyExpr has no inputs, got {}", inputs.len());
                }
                let mut column_paths = Vec::with_capacity(node.column_paths.len());
                let mut string_boundaries = Vec::with_capacity(node.column_paths.len());
                let mut coord_bounds = Vec::with_capacity(node.column_paths.len());
                for p in node.column_paths {
                    column_paths.push(p.segments);
                    string_boundaries.push(p.string_boundaries);
                    coord_bounds.push(match (p.min_bound, p.max_bound) {
                        (Some(lo), Some(hi)) => Some((
                            (i128::from(p.min_bound_high) << 64) | i128::from(lo),
                            (i128::from(p.max_bound_high) << 64) | i128::from(hi),
                        )),
                        _ => None,
                    });
                }
                Ok(Arc::new(
                    sail_delta_lake::clustering::zorder::ZOrderKeyExpr::try_new_with_stats(
                        column_paths,
                        string_boundaries,
                        coord_bounds,
                    )?,
                ))
            }
            other => plan_err!("Unsupported physical expr node: {other:?}"),
        }
    }

    fn try_encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
        _ctx: &PhysicalExprEncodeCtx<'_>,
    ) -> Result<()> {
        // Lambdas are handled in converter.rs, but we leave it here for defensive programming.
        let expr_kind = if let Some(cast) = node.downcast_ref::<SchemaEvolutionCastColumnExpr>() {
            let node = self.try_encode_cast_column_expr(
                cast.input_field().as_ref(),
                cast.target_field().as_ref(),
                cast.matching(),
                cast.cast_mode(),
            )?;
            ExprKind::SchemaEvolutionCast(node)
        } else if let Some(default) = node.downcast_ref::<SchemaEvolutionDefaultExpr>() {
            ExprKind::SchemaEvolutionDefault(r#gen::SchemaEvolutionDefaultExprNode {
                field: try_encode_field_ref(default.field())?,
            })
        } else if let Some(lambda) = node.downcast_ref::<LambdaExpr>() {
            ExprKind::Lambda(LambdaExprNode {
                params: lambda.params().to_vec(),
            })
        } else if let Some(var) = node.downcast_ref::<LambdaVariable>() {
            let index = u32::try_from(var.index()).map_err(|_| {
                plan_datafusion_err!("LambdaVariable index {} does not fit in u32", var.index())
            })?;
            let field = try_encode_field_ref(var.field())?;
            ExprKind::LambdaVariable(LambdaVariableExprNode { index, field })
        } else if let Some(expr) = node.downcast_ref::<IcebergZOrderExpr>() {
            ExprKind::IcebergZorder(r#gen::IcebergZOrderExprNode {
                var_length: expr.var_length(),
                max_output_size: expr.max_output_size(),
            })
        } else if let Some(transform) = node.downcast_ref::<IcebergPartitionTransformExpr>() {
            if transform.transform() == IcebergTransform::Unknown {
                return plan_err!("cannot encode unknown Iceberg partition transform");
            }
            ExprKind::IcebergPartitionTransform(IcebergPartitionTransformExprNode {
                transform: transform.transform().to_string(),
            })
        } else if let Some(hilbert) =
            node.downcast_ref::<sail_delta_lake::clustering::hilbert::HilbertKeyExpr>()
        {
            ExprKind::HilbertKey(HilbertKeyExprNode {
                column_paths: hilbert
                    .column_paths()
                    .iter()
                    .zip(hilbert.string_boundaries().iter())
                    .map(|(segments, string_boundaries)| HilbertColumnPath {
                        segments: segments.clone(),
                        string_boundaries: string_boundaries.clone(),
                    })
                    .collect(),
            })
        } else if let Some(zorder) =
            node.downcast_ref::<sail_delta_lake::clustering::zorder::ZOrderKeyExpr>()
        {
            ExprKind::ZorderKey(ZOrderKeyExprNode {
                column_paths: zorder
                    .column_paths()
                    .iter()
                    .zip(zorder.string_boundaries().iter())
                    .zip(zorder.coord_bounds().iter())
                    .map(|((segments, string_boundaries), bounds)| ZOrderColumnPath {
                        segments: segments.clone(),
                        string_boundaries: string_boundaries.clone(),
                        min_bound: bounds.map(|(lo, _)| lo as u64),
                        max_bound: bounds.map(|(_, hi)| hi as u64),
                        min_bound_high: bounds.map_or(0, |(lo, _)| (lo >> 64) as i64),
                        max_bound_high: bounds.map_or(0, |(_, hi)| (hi >> 64) as i64),
                    })
                    .collect(),
            })
        } else {
            return plan_err!("unsupported physical expr extension: {node}");
        };

        let node = ExtendedPhysicalExprNode {
            expr_kind: Some(expr_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode physical expr: {e}"))
    }
}

impl RemoteExecutionCodec {
    fn decode_udwf_with_codec(
        &self,
        inner_codec: &dyn PhysicalExtensionCodec,
        name: &str,
        buf: &[u8],
    ) -> Result<Arc<WindowUDF>> {
        if buf.is_empty() {
            static DEFAULT_FUNCTIONS: LazyLock<HashMap<String, Arc<WindowUDF>>> =
                LazyLock::new(|| {
                    let mut functions = HashMap::new();
                    for udwf in SessionStateDefaults::default_window_functions() {
                        for name in std::iter::once(udwf.name())
                            .chain(udwf.aliases().iter().map(String::as_str))
                        {
                            functions.insert(name.to_string(), Arc::clone(&udwf));
                        }
                    }
                    functions
                });
            if let Some(udwf) = DEFAULT_FUNCTIONS.get(name) {
                return Ok(Arc::clone(udwf));
            }
        }
        let udwf = ExtendedWindowUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udwf: {e}"))?;
        let ExtendedWindowUdf { udwf_kind } = udwf;
        match udwf_kind {
            Some(UdwfKind::Standard(r#gen::StandardUdwf {})) => match name {
                "cume_dist" => Ok(cume_dist_udwf()),
                "dense_rank" => Ok(dense_rank_udwf()),
                "first" | "first_value" => Ok(first_value_udwf()),
                "lag" => Ok(lag_udwf()),
                "last" | "last_value" => Ok(last_value_udwf()),
                "lead" => Ok(lead_udwf()),
                "nth_value" => Ok(nth_value_udwf()),
                "ntile" => Ok(Arc::new(WindowUDF::from(Ntile::new()))),
                "rank" => Ok(rank_udwf()),
                "row_number" => Ok(row_number_udwf()),
                "percent_rank" => Ok(percent_rank_udwf()),
                _ => plan_err!("Could not find Window Function: {name}"),
            },
            Some(UdwfKind::SparkFirstLastValue(r#gen::SparkFirstLastValueUdwf {
                first,
                ignore_nulls,
                mode,
            })) => {
                let fun = match r#gen::FirstLastValueMode::try_from(mode)
                    .unwrap_or(r#gen::FirstLastValueMode::Unspecified)
                {
                    r#gen::FirstLastValueMode::First => FirstLastValue::first(ignore_nulls),
                    r#gen::FirstLastValueMode::Last => FirstLastValue::last(ignore_nulls),
                    r#gen::FirstLastValueMode::Nth => FirstLastValue::nth(ignore_nulls),
                    r#gen::FirstLastValueMode::NthReversed => {
                        FirstLastValue::nth_reversed(ignore_nulls)
                    }
                    r#gen::FirstLastValueMode::Unspecified => {
                        if first {
                            FirstLastValue::first(ignore_nulls)
                        } else {
                            FirstLastValue::last(ignore_nulls)
                        }
                    }
                };
                Ok(Arc::new(WindowUDF::from(fun)))
            }
            Some(UdwfKind::SparkTemporalRange(r#gen::SparkTemporalRangeUdwf {
                inner_is_udwf,
                inner_name,
                inner_definition,
                distinct,
                start_bound,
                end_bound,
                sort_options,
                inner_arg_count,
                has_filter,
                ignore_nulls,
            })) => {
                let inner = if inner_is_udwf {
                    TemporalRangeInner::WindowUdf {
                        udwf: inner_codec.try_decode_udwf(&inner_name, &inner_definition)?,
                    }
                } else {
                    TemporalRangeInner::Aggregate {
                        udaf: inner_codec.try_decode_udaf(&inner_name, &inner_definition)?,
                        distinct,
                    }
                };
                let start_bound = Self::try_decode_range_bound_mode(start_bound)?;
                let end_bound = Self::try_decode_range_bound_mode(end_bound)?;
                let sort_options = sort_options.ok_or_else(|| {
                    plan_datafusion_err!("SparkTemporalRangeUdwf missing sort_options")
                })?;
                let inner_arg_count = usize::try_from(inner_arg_count).map_err(|_| {
                    plan_datafusion_err!(
                        "SparkTemporalRangeUdwf inner_arg_count {inner_arg_count} does not fit in usize"
                    )
                })?;
                let udwf = SparkTemporalRangeUdwf::new(TemporalRangeConfig {
                    inner,
                    start_bound,
                    end_bound,
                    sort_options: SortOptions {
                        descending: sort_options.descending,
                        nulls_first: sort_options.nulls_first,
                    },
                    inner_arg_count,
                    has_filter,
                    ignore_nulls,
                });
                Ok(Arc::new(WindowUDF::from(udwf)))
            }
            None => plan_err!("ExtendedWindowUdf: no UDWF found for {name}"),
        }
    }

    #[expect(clippy::type_complexity)]
    fn try_decode_cast_column_expr(
        &self,
        node: &CastColumnExprNode,
        inputs: &[Arc<dyn PhysicalExpr>],
        expr_name: &str,
    ) -> Result<(
        Arc<dyn PhysicalExpr>,
        Arc<Field>,
        Arc<Field>,
        StructFieldMatching,
        SchemaEvolutionCastMode,
    )> {
        let CastColumnExprNode {
            input_schema,
            target_schema,
            struct_field_matching,
            cast_mode,
        } = node;
        if inputs.len() != 1 {
            return plan_err!(
                "{expr_name} expects exactly one input, got {}",
                inputs.len()
            );
        }

        let input_schema = try_decode_schema(input_schema)?;
        let target_schema = try_decode_schema(target_schema)?;

        let input_field = input_schema
            .fields()
            .first()
            .ok_or_else(|| plan_datafusion_err!("{expr_name} missing input field"))?
            .as_ref()
            .clone();
        let target_field = target_schema
            .fields()
            .first()
            .ok_or_else(|| plan_datafusion_err!("{expr_name} missing target field"))?
            .as_ref()
            .clone();

        Ok((
            inputs[0].clone(),
            Arc::new(input_field),
            Arc::new(target_field),
            Self::try_decode_struct_field_matching(*struct_field_matching)?,
            Self::try_decode_schema_evolution_cast_mode(*cast_mode)?,
        ))
    }

    fn try_encode_cast_column_expr(
        &self,
        input_field: &Field,
        target_field: &Field,
        matching: StructFieldMatching,
        cast_mode: SchemaEvolutionCastMode,
    ) -> Result<CastColumnExprNode> {
        let input_schema = Schema::new(vec![input_field.clone()]);
        let input_schema = try_encode_schema(&input_schema)?;
        let target_schema = Schema::new(vec![target_field.clone()]);
        let target_schema = try_encode_schema(&target_schema)?;
        Ok(CastColumnExprNode {
            input_schema,
            target_schema,
            struct_field_matching: Self::try_encode_struct_field_matching(matching),
            cast_mode: Self::try_encode_schema_evolution_cast_mode(cast_mode),
        })
    }

    fn try_decode_struct_field_matching(mode: i32) -> Result<StructFieldMatching> {
        match r#gen::StructFieldMatching::try_from(mode)
            .map_err(|_| plan_datafusion_err!("invalid struct field matching mode"))?
        {
            r#gen::StructFieldMatching::Name => Ok(StructFieldMatching::Name),
            r#gen::StructFieldMatching::PhysicalName => Ok(StructFieldMatching::PhysicalName),
            r#gen::StructFieldMatching::FieldId => Ok(StructFieldMatching::FieldId),
            r#gen::StructFieldMatching::CaseInsensitiveName => {
                Ok(StructFieldMatching::CaseInsensitiveName)
            }
        }
    }

    fn try_encode_struct_field_matching(mode: StructFieldMatching) -> i32 {
        (match mode {
            StructFieldMatching::Name => r#gen::StructFieldMatching::Name,
            StructFieldMatching::PhysicalName => r#gen::StructFieldMatching::PhysicalName,
            StructFieldMatching::FieldId => r#gen::StructFieldMatching::FieldId,
            StructFieldMatching::CaseInsensitiveName => {
                r#gen::StructFieldMatching::CaseInsensitiveName
            }
        }) as i32
    }

    fn try_decode_schema_evolution_cast_mode(mode: i32) -> Result<SchemaEvolutionCastMode> {
        match r#gen::SchemaEvolutionCastMode::try_from(mode)
            .map_err(|_| plan_datafusion_err!("invalid schema evolution cast mode"))?
        {
            r#gen::SchemaEvolutionCastMode::Parquet => Ok(SchemaEvolutionCastMode::Parquet),
            r#gen::SchemaEvolutionCastMode::Strict => Ok(SchemaEvolutionCastMode::Strict),
            r#gen::SchemaEvolutionCastMode::RelaxedTimezone => {
                Ok(SchemaEvolutionCastMode::RelaxedTimezone)
            }
        }
    }

    fn try_encode_schema_evolution_cast_mode(mode: SchemaEvolutionCastMode) -> i32 {
        (match mode {
            SchemaEvolutionCastMode::Parquet => r#gen::SchemaEvolutionCastMode::Parquet,
            SchemaEvolutionCastMode::Strict => r#gen::SchemaEvolutionCastMode::Strict,
            SchemaEvolutionCastMode::RelaxedTimezone => {
                r#gen::SchemaEvolutionCastMode::RelaxedTimezone
            }
        }) as i32
    }

    fn parquet_schema_evolution_modes(
        file_scan: &FileScanConfig,
    ) -> Result<(StructFieldMatching, SchemaEvolutionCastMode)> {
        let Some(factory) = file_scan.expr_adapter_factory.as_ref() else {
            return Ok((
                Self::parquet_struct_field_matching(file_scan),
                SchemaEvolutionCastMode::Strict,
            ));
        };

        let field_name = "__sail_schema_evolution_codec_probe";
        let field_id = "1";
        // Every supported identity resolves the same field, while the type difference
        // forces the adapter to expose its matching and cast modes through a cast.
        let logical_field =
            Field::new(field_name, DataType::Int64, true).with_metadata(HashMap::from([
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName
                        .as_ref()
                        .to_string(),
                    field_name.to_string(),
                ),
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref().to_string(),
                    field_id.to_string(),
                ),
            ]));
        let physical_field = Field::new(field_name, DataType::Int32, true).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string())]),
        );
        let logical_schema = Arc::new(Schema::new(vec![logical_field]));
        let physical_schema = Arc::new(Schema::new(vec![physical_field]));
        let adapter = factory.create(logical_schema, physical_schema)?;
        let rewritten = adapter.rewrite(Arc::new(Column::new(field_name, 0)))?;
        if let Some(cast) = rewritten.downcast_ref::<SchemaEvolutionCastColumnExpr>() {
            return Ok((cast.matching(), cast.cast_mode()));
        }

        Ok((
            Self::parquet_struct_field_matching(file_scan),
            SchemaEvolutionCastMode::Strict,
        ))
    }

    fn parquet_struct_field_matching(file_scan: &FileScanConfig) -> StructFieldMatching {
        fn field_or_descendant_contains_metadata(field: &Field, keys: &[&str]) -> bool {
            if keys.iter().any(|key| field.metadata().contains_key(key)) {
                return true;
            }
            match field.data_type() {
                DataType::Struct(fields) => fields
                    .iter()
                    .any(|field| field_or_descendant_contains_metadata(field, keys)),
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::FixedSizeList(field, _)
                | DataType::Map(field, _) => {
                    field_or_descendant_contains_metadata(field.as_ref(), keys)
                }
                _ => false,
            }
        }

        let fields = file_scan
            .file_source()
            .table_schema()
            .file_schema()
            .fields();
        let has_metadata = |keys: &[&str]| {
            fields
                .iter()
                .any(|field| field_or_descendant_contains_metadata(field, keys))
        };

        // `PARQUET:field_id` is present in both Delta name and ID modes, so prefer
        // the mode-specific Delta metadata before using it as a generic fallback.
        if has_metadata(&[
            ColumnMetadataKey::ColumnMappingId.as_ref(),
            ColumnMetadataKey::ParquetFieldId.as_ref(),
        ]) {
            StructFieldMatching::FieldId
        } else if has_metadata(&[ColumnMetadataKey::ColumnMappingPhysicalName.as_ref()]) {
            StructFieldMatching::PhysicalName
        } else if has_metadata(&[PARQUET_FIELD_ID_META_KEY]) {
            StructFieldMatching::FieldId
        } else {
            StructFieldMatching::Name
        }
    }

    fn try_decode_physical_sink_mode(
        &self,
        proto_mode: &r#gen::PhysicalSinkMode,
    ) -> Result<PhysicalSinkMode> {
        let r#gen::PhysicalSinkMode { mode } = proto_mode;
        match mode {
            Some(r#gen::physical_sink_mode::Mode::Append(r#gen::AppendMode {})) => {
                Ok(PhysicalSinkMode::Append)
            }
            Some(r#gen::physical_sink_mode::Mode::Overwrite(r#gen::OverwriteMode {})) => {
                Ok(PhysicalSinkMode::Overwrite)
            }
            Some(r#gen::physical_sink_mode::Mode::OverwriteIf(r#gen::OverwriteIfMode {
                source,
            })) => Ok(PhysicalSinkMode::OverwriteIf {
                condition: None,
                source: source.clone(),
            }),
            Some(r#gen::physical_sink_mode::Mode::ErrorIfExists(r#gen::ErrorIfExistsMode {})) => {
                Ok(PhysicalSinkMode::ErrorIfExists)
            }
            Some(r#gen::physical_sink_mode::Mode::IgnoreIfExists(r#gen::IgnoreIfExistsMode {})) => {
                Ok(PhysicalSinkMode::IgnoreIfExists)
            }
            Some(r#gen::physical_sink_mode::Mode::OverwritePartitions(
                r#gen::OverwritePartitionsMode {},
            )) => Ok(PhysicalSinkMode::OverwritePartitions),
            None => plan_err!("PhysicalSinkMode is missing"),
        }
    }

    fn try_encode_physical_sink_mode(
        &self,
        mode: &PhysicalSinkMode,
    ) -> Result<r#gen::PhysicalSinkMode> {
        let mode = match mode {
            PhysicalSinkMode::Append => {
                r#gen::physical_sink_mode::Mode::Append(r#gen::AppendMode {})
            }
            PhysicalSinkMode::Overwrite => {
                r#gen::physical_sink_mode::Mode::Overwrite(r#gen::OverwriteMode {})
            }
            PhysicalSinkMode::OverwriteIf { source, .. } => {
                r#gen::physical_sink_mode::Mode::OverwriteIf(r#gen::OverwriteIfMode {
                    source: source.clone(),
                })
            }
            PhysicalSinkMode::ErrorIfExists => {
                r#gen::physical_sink_mode::Mode::ErrorIfExists(r#gen::ErrorIfExistsMode {})
            }
            PhysicalSinkMode::IgnoreIfExists => {
                r#gen::physical_sink_mode::Mode::IgnoreIfExists(r#gen::IgnoreIfExistsMode {})
            }
            PhysicalSinkMode::OverwritePartitions => {
                r#gen::physical_sink_mode::Mode::OverwritePartitions(
                    r#gen::OverwritePartitionsMode {},
                )
            }
        };
        Ok(r#gen::PhysicalSinkMode { mode: Some(mode) })
    }

    fn try_decode_deletion_vector_row_operation_mode(
        operation_mode: i32,
    ) -> Result<DeletionVectorRowOperationMode> {
        match r#gen::DeletionVectorRowOperationMode::try_from(operation_mode).map_err(|_| {
            plan_datafusion_err!(
                "invalid deletion-vector row operation mode value: {operation_mode}"
            )
        })? {
            r#gen::DeletionVectorRowOperationMode::Unspecified => {
                plan_err!("deletion-vector row operation mode is unspecified")
            }
            r#gen::DeletionVectorRowOperationMode::Update => {
                Ok(DeletionVectorRowOperationMode::Update)
            }
            r#gen::DeletionVectorRowOperationMode::Delete => {
                Ok(DeletionVectorRowOperationMode::Delete)
            }
            r#gen::DeletionVectorRowOperationMode::Mixed => {
                Ok(DeletionVectorRowOperationMode::Mixed)
            }
        }
    }

    fn try_encode_deletion_vector_row_operation_mode(
        operation_mode: DeletionVectorRowOperationMode,
    ) -> i32 {
        (match operation_mode {
            DeletionVectorRowOperationMode::Update => r#gen::DeletionVectorRowOperationMode::Update,
            DeletionVectorRowOperationMode::Delete => r#gen::DeletionVectorRowOperationMode::Delete,
            DeletionVectorRowOperationMode::Mixed => r#gen::DeletionVectorRowOperationMode::Mixed,
        }) as i32
    }

    fn try_decode_delta_snapshot_context(
        &self,
        context: &r#gen::DeltaSnapshotContext,
    ) -> Result<DeltaSnapshotContext> {
        Ok(DeltaSnapshotContext {
            version: context.version,
            protocol: self.try_decode_json(&context.protocol_json, "Delta protocol")?,
            metadata: self.try_decode_json(&context.metadata_json, "Delta metadata")?,
            txns: self.try_decode_json(&context.txns_json, "Delta transactions")?,
            domain_metadata: self
                .try_decode_json(&context.domain_metadata_json, "Delta domain metadata")?,
            commit_timestamps: self
                .try_decode_json(&context.commit_timestamps_json, "Delta commit timestamps")?,
        })
    }

    fn try_encode_delta_snapshot_context(
        &self,
        context: &DeltaSnapshotContext,
    ) -> Result<r#gen::DeltaSnapshotContext> {
        Ok(r#gen::DeltaSnapshotContext {
            version: context.version,
            protocol_json: self.try_encode_json(&context.protocol, "Delta protocol")?,
            metadata_json: self.try_encode_json(&context.metadata, "Delta metadata")?,
            txns_json: self.try_encode_json(&context.txns, "Delta transactions")?,
            domain_metadata_json: self
                .try_encode_json(&context.domain_metadata, "Delta domain metadata")?,
            commit_timestamps_json: self
                .try_encode_json(&context.commit_timestamps, "Delta commit timestamps")?,
        })
    }

    fn try_decode_delta_commit_context(
        &self,
        context: &r#gen::DeltaCommitContext,
    ) -> Result<DeltaCommitContext> {
        let base_snapshot = context
            .base_snapshot
            .as_ref()
            .map(|context| self.try_decode_delta_snapshot_context(context))
            .transpose()?;
        Ok(DeltaCommitContext {
            base_snapshot,
            transaction: context
                .transaction_json
                .as_deref()
                .map(|s| self.try_decode_json(s, "Delta transaction"))
                .transpose()?,
            identity_columns_to_track: context.identity_columns_to_track.clone(),
            identity_writer_partitions: context
                .identity_writer_partitions
                .map(usize::try_from)
                .transpose()
                .map_err(|_| {
                    plan_datafusion_err!("identity writer partition count is too large")
                })?,
            domain_metadata_actions: context
                .domain_metadata_actions_json
                .as_deref()
                .map(|s| self.try_decode_json(s, "Delta domain metadata actions"))
                .transpose()?
                .unwrap_or_default(),
            reads_target_table: context.reads_target_table,
            rearrange_only: context.rearrange_only,
        })
    }

    fn try_encode_delta_commit_context(
        &self,
        context: &DeltaCommitContext,
    ) -> Result<r#gen::DeltaCommitContext> {
        let base_snapshot = context
            .base_snapshot
            .as_ref()
            .map(|context| self.try_encode_delta_snapshot_context(context))
            .transpose()?;
        Ok(r#gen::DeltaCommitContext {
            base_snapshot,
            transaction_json: context
                .transaction
                .as_ref()
                .map(|txn| self.try_encode_json(txn, "Delta transaction"))
                .transpose()?,
            identity_columns_to_track: context.identity_columns_to_track.clone(),
            identity_writer_partitions: context
                .identity_writer_partitions
                .map(|count| count as u64),
            domain_metadata_actions_json: (!context.domain_metadata_actions.is_empty())
                .then(|| {
                    self.try_encode_json(
                        &context.domain_metadata_actions,
                        "Delta domain metadata actions",
                    )
                })
                .transpose()?,
            reads_target_table: context.reads_target_table,
            rearrange_only: context.rearrange_only,
        })
    }

    fn try_decode_delta_write_context(
        &self,
        context: &r#gen::DeltaWriteContext,
    ) -> Result<DeltaWriteContext> {
        let commit_context = match context.commit_context {
            Some(ref context) => self.try_decode_delta_commit_context(context)?,
            None => return plan_err!("Missing commit_context for DeltaWriteContext"),
        };
        let initial_actions = context
            .initial_actions_json
            .iter()
            .map(|action| self.try_decode_json::<Action>(action, "Delta initial action"))
            .collect::<Result<Vec<_>>>()?;
        let schema_actions = context
            .schema_actions_json
            .iter()
            .map(|action| self.try_decode_json::<Action>(action, "Delta schema action"))
            .collect::<Result<Vec<_>>>()?;
        let operation = context
            .operation_json
            .as_deref()
            .map(|operation| self.try_decode_json::<DeltaOperation>(operation, "Delta operation"))
            .transpose()?;
        let logical_kernel_for_mapping = context
            .logical_kernel_for_mapping_json
            .as_deref()
            .map(|schema| self.try_decode_json::<StructType>(schema, "Delta logical schema"))
            .transpose()?;

        Ok(DeltaWriteContext {
            commit_context,
            final_schema: self.try_decode_json(&context.final_schema_json, "Delta final schema")?,
            effective_column_mapping_mode: self
                .try_decode_delta_column_mapping_mode(context.effective_column_mapping_mode)?,
            initial_actions,
            schema_actions,
            operation,
            logical_kernel_for_mapping,
            physical_partition_columns: context.physical_partition_columns.clone(),
        })
    }

    fn try_encode_delta_write_context(
        &self,
        context: &DeltaWriteContext,
    ) -> Result<r#gen::DeltaWriteContext> {
        let initial_actions_json = context
            .initial_actions
            .iter()
            .map(|action| self.try_encode_json(action, "Delta initial action"))
            .collect::<Result<Vec<_>>>()?;
        let schema_actions_json = context
            .schema_actions
            .iter()
            .map(|action| self.try_encode_json(action, "Delta schema action"))
            .collect::<Result<Vec<_>>>()?;
        let operation_json = context
            .operation
            .as_ref()
            .map(|operation| self.try_encode_json(operation, "Delta operation"))
            .transpose()?;
        let logical_kernel_for_mapping_json = context
            .logical_kernel_for_mapping
            .as_ref()
            .map(|schema| self.try_encode_json(schema, "Delta logical schema"))
            .transpose()?;

        Ok(r#gen::DeltaWriteContext {
            commit_context: Some(self.try_encode_delta_commit_context(&context.commit_context)?),
            final_schema_json: self.try_encode_json(&context.final_schema, "Delta final schema")?,
            effective_column_mapping_mode: Self::try_encode_delta_column_mapping_mode(
                context.effective_column_mapping_mode,
            )?,
            initial_actions_json,
            schema_actions_json,
            operation_json,
            logical_kernel_for_mapping_json,
            physical_partition_columns: context.physical_partition_columns.clone(),
        })
    }

    fn try_decode_delta_column_mapping_mode(&self, mode: i32) -> Result<ColumnMappingMode> {
        match r#gen::DeltaColumnMappingMode::try_from(mode)
            .map_err(|_| plan_datafusion_err!("invalid Delta column mapping mode"))?
        {
            r#gen::DeltaColumnMappingMode::None => Ok(ColumnMappingMode::None),
            r#gen::DeltaColumnMappingMode::Name => Ok(ColumnMappingMode::Name),
            r#gen::DeltaColumnMappingMode::Id => Ok(ColumnMappingMode::Id),
        }
    }

    fn try_encode_delta_column_mapping_mode(mode: ColumnMappingMode) -> Result<i32> {
        Ok((match mode {
            ColumnMappingMode::None => r#gen::DeltaColumnMappingMode::None,
            ColumnMappingMode::Name => r#gen::DeltaColumnMappingMode::Name,
            ColumnMappingMode::Id => r#gen::DeltaColumnMappingMode::Id,
        }) as i32)
    }

    fn try_decode_command_output(output: i32) -> Result<CommandOutput> {
        match r#gen::CommandOutput::try_from(output)
            .map_err(|_| plan_datafusion_err!("invalid command output"))?
        {
            r#gen::CommandOutput::Empty => Ok(CommandOutput::Empty),
            r#gen::CommandOutput::Count => Ok(CommandOutput::Count),
            r#gen::CommandOutput::AffectedRows => Ok(CommandOutput::AffectedRows),
            r#gen::CommandOutput::MergeRows => Ok(CommandOutput::MergeRows),
            r#gen::CommandOutput::Unspecified => plan_err!("command output is unspecified"),
        }
    }

    fn encode_command_output(output: CommandOutput) -> i32 {
        (match output {
            CommandOutput::Empty => r#gen::CommandOutput::Empty,
            CommandOutput::Count => r#gen::CommandOutput::Count,
            CommandOutput::AffectedRows => r#gen::CommandOutput::AffectedRows,
            CommandOutput::MergeRows => r#gen::CommandOutput::MergeRows,
        }) as i32
    }

    fn try_decode_iceberg_snapshot_update_kind(kind: i32) -> Result<SnapshotUpdateKind> {
        match r#gen::IcebergSnapshotUpdateKind::try_from(kind)
            .map_err(|_| plan_datafusion_err!("invalid Iceberg snapshot update kind"))?
        {
            r#gen::IcebergSnapshotUpdateKind::FastAppend => Ok(SnapshotUpdateKind::FastAppend),
            r#gen::IcebergSnapshotUpdateKind::FullOverwrite => {
                Ok(SnapshotUpdateKind::FullOverwrite)
            }
            r#gen::IcebergSnapshotUpdateKind::RowDelta => Ok(SnapshotUpdateKind::RowDelta),
            r#gen::IcebergSnapshotUpdateKind::CopyOnWrite => Ok(SnapshotUpdateKind::CopyOnWrite),
            r#gen::IcebergSnapshotUpdateKind::RewriteDataFiles => {
                Ok(SnapshotUpdateKind::RewriteDataFiles)
            }
            r#gen::IcebergSnapshotUpdateKind::RowLevelRewrite => {
                Ok(SnapshotUpdateKind::RowLevelRewrite)
            }
            r#gen::IcebergSnapshotUpdateKind::Truncate => Ok(SnapshotUpdateKind::Truncate),
            r#gen::IcebergSnapshotUpdateKind::Unspecified => {
                plan_err!("Iceberg snapshot update kind is unspecified")
            }
        }
    }

    fn try_encode_iceberg_snapshot_update_kind(kind: SnapshotUpdateKind) -> i32 {
        (match kind {
            SnapshotUpdateKind::Truncate => r#gen::IcebergSnapshotUpdateKind::Truncate,
            SnapshotUpdateKind::FastAppend => r#gen::IcebergSnapshotUpdateKind::FastAppend,
            SnapshotUpdateKind::FullOverwrite => r#gen::IcebergSnapshotUpdateKind::FullOverwrite,
            SnapshotUpdateKind::RowDelta => r#gen::IcebergSnapshotUpdateKind::RowDelta,
            SnapshotUpdateKind::CopyOnWrite => r#gen::IcebergSnapshotUpdateKind::CopyOnWrite,
            SnapshotUpdateKind::RewriteDataFiles => {
                r#gen::IcebergSnapshotUpdateKind::RewriteDataFiles
            }
            SnapshotUpdateKind::RowLevelRewrite => {
                r#gen::IcebergSnapshotUpdateKind::RowLevelRewrite
            }
        }) as i32
    }

    fn try_decode_json<T: DeserializeOwned>(&self, value: &str, description: &str) -> Result<T> {
        serde_json::from_str(value)
            .map_err(|e| plan_datafusion_err!("failed to decode {description}: {e}"))
    }

    fn try_encode_json<T: Serialize + ?Sized>(
        &self,
        value: &T,
        description: &str,
    ) -> Result<String> {
        serde_json::to_string(value)
            .map_err(|e| plan_datafusion_err!("failed to encode {description}: {e}"))
    }

    fn try_decode_lakehouse_table(&self, value: &str) -> Result<Option<LakehouseExecutionContext>> {
        if value.is_empty() {
            Ok(None)
        } else {
            self.try_decode_json(value, "lakehouse execution context")
                .map(Some)
        }
    }

    fn try_encode_lakehouse_table(
        &self,
        value: Option<&LakehouseExecutionContext>,
    ) -> Result<String> {
        value
            .map(|value| self.try_encode_json(value, "lakehouse execution context"))
            .unwrap_or_else(|| Ok(String::new()))
    }

    fn try_decode_catalog_partition_field(
        &self,
        field: &r#gen::CatalogPartitionFieldNode,
    ) -> Result<CatalogPartitionField> {
        let transform_kind = r#gen::PartitionTransformKind::try_from(field.transform_kind)
            .map_err(|_| plan_datafusion_err!("invalid partition transform kind"))?;
        let transform = match transform_kind {
            r#gen::PartitionTransformKind::Unspecified
            | r#gen::PartitionTransformKind::Identity => None,
            r#gen::PartitionTransformKind::Year => Some(PartitionTransform::Year),
            r#gen::PartitionTransformKind::Month => Some(PartitionTransform::Month),
            r#gen::PartitionTransformKind::Day => Some(PartitionTransform::Day),
            r#gen::PartitionTransformKind::Hour => Some(PartitionTransform::Hour),
            r#gen::PartitionTransformKind::Bucket => {
                Some(PartitionTransform::Bucket(field.transform_value))
            }
            r#gen::PartitionTransformKind::Truncate => {
                Some(PartitionTransform::Truncate(field.transform_value))
            }
        };
        Ok(CatalogPartitionField {
            column: field.column.clone(),
            transform,
        })
    }

    fn try_encode_catalog_partition_field(
        &self,
        field: &CatalogPartitionField,
    ) -> Result<r#gen::CatalogPartitionFieldNode> {
        let (transform_kind, transform_value) = match field.transform {
            None => (r#gen::PartitionTransformKind::Unspecified as i32, 0),
            Some(PartitionTransform::Identity) => {
                (r#gen::PartitionTransformKind::Identity as i32, 0)
            }
            Some(PartitionTransform::Year) => (r#gen::PartitionTransformKind::Year as i32, 0),
            Some(PartitionTransform::Month) => (r#gen::PartitionTransformKind::Month as i32, 0),
            Some(PartitionTransform::Day) => (r#gen::PartitionTransformKind::Day as i32, 0),
            Some(PartitionTransform::Hour) => (r#gen::PartitionTransformKind::Hour as i32, 0),
            Some(PartitionTransform::Bucket(n)) => {
                (r#gen::PartitionTransformKind::Bucket as i32, n)
            }
            Some(PartitionTransform::Truncate(w)) => {
                (r#gen::PartitionTransformKind::Truncate as i32, w)
            }
        };
        Ok(r#gen::CatalogPartitionFieldNode {
            column: field.column.clone(),
            transform_kind,
            transform_value,
        })
    }

    fn try_decode_stream_udf(&self, udf: &ExtendedStreamUdf) -> Result<Arc<dyn StreamUDF>> {
        let ExtendedStreamUdf { stream_udf_kind } = udf;
        let stream_udf_kind = match stream_udf_kind {
            Some(x) => x,
            None => return plan_err!("ExtendedStreamUdf: no UDF found"),
        };
        let udf: Arc<dyn StreamUDF> = match stream_udf_kind {
            StreamUdfKind::PySparkScalarPandasIter(r#gen::PySparkScalarPandasIterUdf {
                name,
                payload,
                output_schema,
                config,
            }) => {
                let config = config.as_ref().ok_or_else(|| {
                    plan_datafusion_err!("missing config for PySparkScalarPandasIterUDF")
                })?;
                Arc::new(PySparkScalarPandasIterUDF::try_new(
                    name.clone(),
                    payload.clone(),
                    Arc::new(try_decode_schema(output_schema)?),
                    Arc::new(self.try_decode_pyspark_udf_config(config)?),
                )?)
            }
            StreamUdfKind::PySparkMapIter(r#gen::PySparkMapIterUdf {
                kind,
                name,
                payload,
                input_names,
                output_schema,
                config,
            }) => {
                let kind = self.try_decode_pyspark_map_iter_kind(*kind)?;
                let output_schema = try_decode_schema(output_schema)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(config)?,
                    None => return plan_err!("missing config for PySparkMapIterUDF"),
                };
                Arc::new(PySparkMapIterUDF::new(
                    kind,
                    name.clone(),
                    payload.clone(),
                    input_names.clone(),
                    Arc::new(output_schema),
                    Arc::new(config),
                ))
            }
            StreamUdfKind::PySparkUdtf(r#gen::PySparkUdtf {
                kind,
                name,
                payload,
                input_names,
                input_types,
                passthrough_columns,
                function_return_type,
                function_output_names,
                deterministic,
                config,
            }) => {
                let kind = self.try_decode_pyspark_udtf_kind(*kind)?;
                let input_types = input_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let function_return_type = self.try_decode_data_type(function_return_type)?;
                let function_output_names = if function_output_names.is_empty() {
                    None
                } else {
                    Some(function_output_names.clone())
                };
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(config)?,
                    None => return plan_err!("missing config for PySparkUdtf"),
                };
                Arc::new(PySparkUDTF::try_new(
                    kind,
                    name.clone(),
                    payload.clone(),
                    input_names.clone(),
                    input_types,
                    *passthrough_columns as usize,
                    function_return_type,
                    function_output_names,
                    *deterministic,
                    Arc::new(config),
                )?)
            }
        };
        Ok(udf)
    }

    fn try_encode_stream_udf(&self, udf: &dyn StreamUDF) -> Result<ExtendedStreamUdf> {
        let udf = udf as &dyn Any;
        let stream_udf_kind = if let Some(func) = udf.downcast_ref::<PySparkScalarPandasIterUDF>() {
            StreamUdfKind::PySparkScalarPandasIter(r#gen::PySparkScalarPandasIterUdf {
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                output_schema: try_encode_schema(func.output_schema().as_ref())?,
                config: Some(self.try_encode_pyspark_udf_config(func.config())?),
            })
        } else if let Some(func) = udf.downcast_ref::<PySparkMapIterUDF>() {
            let kind = self.try_encode_pyspark_map_iter_kind(func.kind())?;
            let output_schema = try_encode_schema(func.output_schema().as_ref())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            StreamUdfKind::PySparkMapIter(r#gen::PySparkMapIterUdf {
                kind,
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                input_names: func.input_names().to_vec(),
                output_schema,
                config: Some(config),
            })
        } else if let Some(func) = udf.downcast_ref::<PySparkUDTF>() {
            let kind = self.try_encode_pyspark_udtf_kind(func.kind())?;
            let input_types = func
                .input_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let function_return_type = self.try_encode_data_type(func.function_return_type())?;
            let function_output_names = func
                .function_output_names()
                .as_ref()
                .map(|x| x.to_vec())
                .unwrap_or_default();
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            StreamUdfKind::PySparkUdtf(r#gen::PySparkUdtf {
                kind,
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                input_names: func.input_names().to_vec(),
                input_types,
                passthrough_columns: func.passthrough_columns() as u64,
                function_return_type,
                function_output_names,
                deterministic: func.deterministic(),
                config: Some(config),
            })
        } else {
            return plan_err!("unknown StreamUDF type");
        };
        Ok(ExtendedStreamUdf {
            stream_udf_kind: Some(stream_udf_kind),
        })
    }

    fn try_decode_projection(&self, projection: &[u64]) -> Result<Vec<usize>> {
        let projection = projection
            .iter()
            .map(|x| {
                usize::try_from(*x)
                    .map_err(|_| plan_datafusion_err!("failed to decode projection index: {x}"))
            })
            .collect::<Result<_>>()?;
        Ok(projection)
    }

    fn try_encode_projection(&self, projection: &[usize]) -> Result<Vec<u64>> {
        let projection = projection
            .iter()
            .map(|x| {
                u64::try_from(*x)
                    .map_err(|_| plan_datafusion_err!("failed to encode projection index: {x}"))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(projection)
    }

    fn delta_pushdown_filter_schema<'a>(
        table_schema: &'a Schema,
        scan_config: &'a sail_delta_lake::datasource::DeltaScanConfig,
    ) -> std::borrow::Cow<'a, Schema> {
        let base = scan_config.schema.as_deref().unwrap_or(table_schema);
        if scan_config.file_column_name.is_none()
            && scan_config.commit_version_column_name.is_none()
            && scan_config.commit_timestamp_column_name.is_none()
            && scan_config.row_index_column_name.is_none()
        {
            return std::borrow::Cow::Borrowed(base);
        }
        let mut fields = base.fields().to_vec();
        if let Some(name) = &scan_config.file_column_name {
            fields.push(Arc::new(Field::new(name, DataType::Utf8, true)));
        }
        if let Some(name) = &scan_config.commit_version_column_name {
            fields.push(Arc::new(Field::new(name, DataType::Int64, true)));
        }
        if let Some(name) = &scan_config.commit_timestamp_column_name {
            fields.push(Arc::new(Field::new(name, DataType::Int64, true)));
        }
        if let Some(name) = &scan_config.row_index_column_name {
            fields.push(Arc::new(Field::new(name, DataType::Int64, false)));
        }
        std::borrow::Cow::Owned(Schema::new(fields))
    }

    fn try_decode_physical_projection_exprs(
        &self,
        projection: &[r#gen::PhysicalProjectionExpr],
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Option<ProjectionExprs>> {
        if projection.is_empty() {
            return Ok(None);
        }
        projection
            .iter()
            .map(|projection| {
                Ok(ProjectionExpr::new(
                    try_decode_physical_expr_with_converter(
                        ctx,
                        self,
                        proto_converter,
                        &projection.expression,
                        schema,
                    )?,
                    projection.alias.clone(),
                ))
            })
            .collect::<Result<Vec<_>>>()
            .map(ProjectionExprs::new)
            .map(Some)
    }

    fn try_encode_physical_projection_exprs(
        &self,
        projection: Option<&ProjectionExprs>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Vec<r#gen::PhysicalProjectionExpr>> {
        projection
            .into_iter()
            .flat_map(ProjectionExprs::iter)
            .map(|projection| {
                Ok(r#gen::PhysicalProjectionExpr {
                    expression: try_encode_physical_expr_with_converter(
                        self,
                        proto_converter,
                        &projection.expr,
                    )?,
                    alias: projection.alias.clone(),
                })
            })
            .collect()
    }

    fn try_decode_lex_ordering(
        &self,
        lex_ordering: &r#gen::LexOrdering,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<LexOrdering> {
        let lex_ordering: Vec<PhysicalSortExprNode> = lex_ordering
            .values
            .iter()
            .map(|x| try_decode_message(x))
            .collect::<Result<_>>()?;
        let lex_ordering = LexOrdering::new(
            parse_physical_sort_exprs(
                &lex_ordering,
                &PhysicalPlanDecodeContext::new(ctx, self),
                schema,
                proto_converter,
            )
            .map_err(|e| plan_datafusion_err!("failed to decode lex ordering: {e}"))?,
        );
        match lex_ordering {
            Some(lex_ordering) => Ok(lex_ordering),
            None => plan_err!("failed to decode lex ordering: invalid sort expressions"),
        }
    }

    fn decode_sink_sort_order(
        &self,
        sort_order: Option<r#gen::PhysicalSortExprNodeCollection>,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Option<LexRequirement>> {
        sort_order
            .map(|order| {
                let nodes = order
                    .physical_sort_expr_nodes
                    .iter()
                    .map(|node| try_decode_message(node))
                    .collect::<Result<Vec<PhysicalSortExprNode>>>()?;
                parse_physical_sort_exprs(
                    &nodes,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                    schema,
                    proto_converter,
                )
                .map(|exprs| LexRequirement::new(exprs.into_iter().map(Into::into)))
            })
            .transpose()
            .map(Option::flatten)
    }

    fn try_encode_lex_ordering(
        &self,
        lex_ordering: &LexOrdering,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::LexOrdering> {
        let lex_ordering =
            serialize_physical_sort_exprs(lex_ordering.to_vec(), self, proto_converter)?;
        let lex_ordering = lex_ordering
            .into_iter()
            .map(try_encode_message)
            .collect::<Result<_>>()?;
        Ok(r#gen::LexOrdering {
            values: lex_ordering,
        })
    }

    fn try_decode_partitioned_top_k_window_fn_kind(kind: i32) -> Result<WindowFnKind> {
        match r#gen::PartitionedTopKWindowFnKind::try_from(kind).map_err(|_| {
            plan_datafusion_err!("invalid PartitionedTopKExec window function kind: {kind}")
        })? {
            r#gen::PartitionedTopKWindowFnKind::Unspecified => {
                plan_err!("PartitionedTopKExec window function kind is unspecified")
            }
            r#gen::PartitionedTopKWindowFnKind::RowNumber => Ok(WindowFnKind::RowNumber),
            r#gen::PartitionedTopKWindowFnKind::Rank => Ok(WindowFnKind::Rank),
            r#gen::PartitionedTopKWindowFnKind::DenseRank => Ok(WindowFnKind::DenseRank),
        }
    }

    fn try_encode_partitioned_top_k_window_fn_kind(kind: WindowFnKind) -> i32 {
        (match kind {
            WindowFnKind::RowNumber => r#gen::PartitionedTopKWindowFnKind::RowNumber,
            WindowFnKind::Rank => r#gen::PartitionedTopKWindowFnKind::Rank,
            WindowFnKind::DenseRank => r#gen::PartitionedTopKWindowFnKind::DenseRank,
        }) as i32
    }

    fn try_decode_lex_orderings(
        &self,
        lex_orderings: &[r#gen::LexOrdering],
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Vec<LexOrdering>> {
        let mut result: Vec<LexOrdering> = vec![];
        for lex_ordering in lex_orderings {
            let lex_ordering =
                self.try_decode_lex_ordering(lex_ordering, schema, ctx, proto_converter)?;
            result.push(lex_ordering);
        }
        Ok(result)
    }

    fn try_encode_lex_orderings(
        &self,
        lex_orderings: &[LexOrdering],
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Vec<r#gen::LexOrdering>> {
        let mut result = vec![];
        for lex_ordering in lex_orderings {
            let lex_ordering = self.try_encode_lex_ordering(lex_ordering, proto_converter)?;
            result.push(lex_ordering)
        }
        Ok(result)
    }

    fn try_decode_constraint(&self, constraint: &r#gen::Constraint) -> Result<Constraint> {
        let r#gen::Constraint { kind: Some(kind) } = constraint else {
            return plan_err!("missing constraint kind");
        };
        match kind {
            r#gen::constraint::Kind::PrimaryKey(r#gen::PrimaryKeyConstraint { indices }) => {
                let indices = indices.iter().map(|x| *x as usize).collect();
                Ok(Constraint::PrimaryKey(indices))
            }
            r#gen::constraint::Kind::Unique(r#gen::UniqueConstraint { indices }) => {
                let indices = indices.iter().map(|x| *x as usize).collect();
                Ok(Constraint::Unique(indices))
            }
        }
    }

    fn try_encode_constraint(&self, constraint: &Constraint) -> Result<r#gen::Constraint> {
        let kind = match constraint {
            Constraint::PrimaryKey(indices) => {
                let indices = indices.iter().map(|x| *x as u64).collect();
                r#gen::constraint::Kind::PrimaryKey(r#gen::PrimaryKeyConstraint { indices })
            }
            Constraint::Unique(indices) => {
                let indices = indices.iter().map(|x| *x as u64).collect();
                r#gen::constraint::Kind::Unique(r#gen::UniqueConstraint { indices })
            }
        };
        Ok(r#gen::Constraint { kind: Some(kind) })
    }

    fn try_decode_equivalence_class(
        &self,
        class: &r#gen::EquivalenceClass,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<EquivalenceClass> {
        let r#gen::EquivalenceClass { exprs } = class;
        let exprs = exprs
            .iter()
            .map(|expr| {
                try_decode_physical_expr_with_converter(ctx, self, proto_converter, expr, schema)
            })
            .collect::<Result<Vec<_>>>()?;
        // The constants are set by the equivalence properties, so we do nothing here.
        Ok(EquivalenceClass::new(exprs))
    }

    fn try_encode_equivalence_class(
        &self,
        class: &EquivalenceClass,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::EquivalenceClass> {
        let exprs = class
            .iter()
            .filter(|expr| !uses_stage_scalar(expr))
            .map(|expr| try_encode_physical_expr_with_converter(self, proto_converter, expr))
            .collect::<Result<Vec<_>>>()?;
        Ok(r#gen::EquivalenceClass { exprs })
    }

    fn try_decode_constant_expression(
        &self,
        const_expr: &r#gen::ConstantExpr,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<ConstExpr> {
        let r#gen::ConstantExpr {
            expr,
            across_partitions,
        } = const_expr;
        let expr =
            try_decode_physical_expr_with_converter(ctx, self, proto_converter, expr, schema)?;
        let across_partitions = match across_partitions {
            Some(x) => self.try_decode_constant_across_partitions(x)?,
            None => return plan_err!("missing constant expression across partitions"),
        };
        Ok(ConstExpr::new(expr, across_partitions))
    }

    fn try_encode_constant_expression(
        &self,
        const_expr: &ConstExpr,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::ConstantExpr> {
        let expr =
            try_encode_physical_expr_with_converter(self, proto_converter, &const_expr.expr)?;
        let across_partitions =
            self.try_encode_constant_across_partitions(&const_expr.across_partitions)?;
        Ok(r#gen::ConstantExpr {
            expr,
            across_partitions: Some(across_partitions),
        })
    }

    fn try_decode_constant_across_partitions(
        &self,
        constant: &r#gen::ConstantAcrossPartitions,
    ) -> Result<AcrossPartitions> {
        let r#gen::ConstantAcrossPartitions { kind: Some(kind) } = constant else {
            return plan_err!("missing constant across partitions kind");
        };
        match kind {
            r#gen::constant_across_partitions::Kind::Uniform(r#gen::UniformConstant { value }) => {
                let value = value
                    .as_ref()
                    .map(|x| self.try_decode_scalar_value(x))
                    .transpose()?;
                Ok(AcrossPartitions::Uniform(value))
            }
            r#gen::constant_across_partitions::Kind::Heterogeneous(
                r#gen::HeterogeneousConstant {},
            ) => Ok(AcrossPartitions::Heterogeneous),
        }
    }

    fn try_encode_constant_across_partitions(
        &self,
        constant: &AcrossPartitions,
    ) -> Result<r#gen::ConstantAcrossPartitions> {
        let kind = match constant {
            AcrossPartitions::Uniform(value) => {
                let value = value
                    .as_ref()
                    .map(|x| self.try_encode_scalar_value(x))
                    .transpose()?;
                r#gen::constant_across_partitions::Kind::Uniform(r#gen::UniformConstant { value })
            }
            AcrossPartitions::Heterogeneous => {
                r#gen::constant_across_partitions::Kind::Heterogeneous(
                    r#gen::HeterogeneousConstant {},
                )
            }
        };
        Ok(r#gen::ConstantAcrossPartitions { kind: Some(kind) })
    }

    fn try_decode_equivalence_group(
        &self,
        eq_group: &r#gen::EquivalenceGroup,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<EquivalenceGroup> {
        let r#gen::EquivalenceGroup { classes } = eq_group;
        let classes = classes
            .iter()
            .map(|class| self.try_decode_equivalence_class(class, schema, ctx, proto_converter))
            .collect::<Result<Vec<_>>>()?;
        Ok(EquivalenceGroup::new(classes))
    }

    fn try_encode_equivalence_group(
        &self,
        eq_group: &EquivalenceGroup,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::EquivalenceGroup> {
        let classes = eq_group
            .iter()
            .map(|class| self.try_encode_equivalence_class(class, proto_converter))
            .collect::<Result<Vec<_>>>()?;
        let classes = classes
            .into_iter()
            .filter(|class| !class.exprs.is_empty())
            .collect();
        Ok(r#gen::EquivalenceGroup { classes })
    }

    fn try_decode_equivalence_properties(
        &self,
        eq_properties: &r#gen::EquivalenceProperties,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<EquivalenceProperties> {
        let r#gen::EquivalenceProperties {
            eq_group,
            constants,
            orderings,
            constraints,
            schema,
        } = eq_properties;
        let schema = try_decode_schema(schema)?;
        let eq_group = match eq_group {
            Some(x) => self.try_decode_equivalence_group(x, &schema, ctx, proto_converter)?,
            None => return plan_err!("missing equivalence group"),
        };
        let constants = constants
            .iter()
            .map(|x| self.try_decode_constant_expression(x, &schema, ctx, proto_converter))
            .collect::<Result<Vec<_>>>()?;
        let orderings = self.try_decode_lex_orderings(orderings, &schema, ctx, proto_converter)?;
        let constraints = constraints
            .iter()
            .map(|x| self.try_decode_constraint(x))
            .collect::<Result<Vec<_>>>()?;
        let mut eq_properties =
            EquivalenceProperties::new_with_orderings(Arc::new(schema), orderings)
                .with_constraints(Constraints::new_unverified(constraints));
        eq_properties.add_equivalence_group(eq_group)?;
        eq_properties.add_constants(constants)?;
        Ok(eq_properties)
    }

    fn try_encode_equivalence_properties(
        &self,
        eq_properties: &EquivalenceProperties,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::EquivalenceProperties> {
        let schema = try_encode_schema(eq_properties.schema().as_ref())?;
        let eq_group =
            self.try_encode_equivalence_group(eq_properties.eq_group(), proto_converter)?;
        let constants = eq_properties
            .constants()
            .iter()
            .filter(|constant| !uses_stage_scalar(&constant.expr))
            .map(|x| self.try_encode_constant_expression(x, proto_converter))
            .collect::<Result<Vec<_>>>()?;
        let orderings = eq_properties
            .oeq_class()
            .iter()
            .filter(|ordering| !ordering.iter().any(|expr| uses_stage_scalar(&expr.expr)))
            .map(|ordering| self.try_encode_lex_ordering(ordering, proto_converter))
            .collect::<Result<_>>()?;
        let constraints = eq_properties
            .constraints()
            .iter()
            .map(|x| self.try_encode_constraint(x))
            .collect::<Result<Vec<_>>>()?;
        Ok(r#gen::EquivalenceProperties {
            eq_group: Some(eq_group),
            constants,
            orderings,
            constraints,
            schema,
        })
    }

    fn try_decode_show_string_style(&self, style: i32) -> Result<ShowStringStyle> {
        let style = r#gen::ShowStringStyle::try_from(style)
            .map_err(|e| plan_datafusion_err!("failed to decode style: {e}"))?;
        let style = match style {
            r#gen::ShowStringStyle::Default => ShowStringStyle::Default,
            r#gen::ShowStringStyle::Vertical => ShowStringStyle::Vertical,
            r#gen::ShowStringStyle::Html => ShowStringStyle::Html,
        };
        Ok(style)
    }

    fn try_encode_show_string_style(&self, style: ShowStringStyle) -> Result<i32> {
        let style = match style {
            ShowStringStyle::Default => r#gen::ShowStringStyle::Default,
            ShowStringStyle::Vertical => r#gen::ShowStringStyle::Vertical,
            ShowStringStyle::Html => r#gen::ShowStringStyle::Html,
        };
        Ok(style as i32)
    }

    fn try_decode_pyspark_udf_kind(&self, kind: i32) -> Result<PySparkUdfKind> {
        let kind = r#gen::PySparkUdfKind::try_from(kind)
            .map_err(|e| plan_datafusion_err!("failed to decode pyspark UDF kind: {e}"))?;
        let kind = match kind {
            r#gen::PySparkUdfKind::Batch => PySparkUdfKind::Batch,
            r#gen::PySparkUdfKind::ArrowBatch => PySparkUdfKind::ArrowBatch,
            r#gen::PySparkUdfKind::ScalarPandas => PySparkUdfKind::ScalarPandas,
            r#gen::PySparkUdfKind::ScalarPandasIter => PySparkUdfKind::ScalarPandasIter,
            // Spark 4.0 Arrow-native scalar UDF kinds
            r#gen::PySparkUdfKind::ScalarArrow => PySparkUdfKind::ScalarArrow,
            r#gen::PySparkUdfKind::ScalarArrowIter => PySparkUdfKind::ScalarArrowIter,
        };
        Ok(kind)
    }

    fn try_encode_pyspark_udf_kind(&self, kind: PySparkUdfKind) -> Result<i32> {
        let kind = match kind {
            PySparkUdfKind::Batch => r#gen::PySparkUdfKind::Batch,
            PySparkUdfKind::ArrowBatch => r#gen::PySparkUdfKind::ArrowBatch,
            PySparkUdfKind::ScalarPandas => r#gen::PySparkUdfKind::ScalarPandas,
            PySparkUdfKind::ScalarPandasIter => r#gen::PySparkUdfKind::ScalarPandasIter,
            PySparkUdfKind::ScalarArrow => r#gen::PySparkUdfKind::ScalarArrow,
            PySparkUdfKind::ScalarArrowIter => r#gen::PySparkUdfKind::ScalarArrowIter,
        };
        Ok(kind as i32)
    }

    // Decode/encode grouped aggregate UDF kind (Pandas vs Arrow)
    fn try_decode_pyspark_group_agg_kind(&self, kind: i32) -> Result<PySparkGroupAggKind> {
        let kind = r#gen::PySparkGroupAggKind::try_from(kind)
            .map_err(|e| plan_datafusion_err!("failed to decode pyspark group agg kind: {e}"))?;
        let kind = match kind {
            r#gen::PySparkGroupAggKind::Pandas => PySparkGroupAggKind::Pandas,
            r#gen::PySparkGroupAggKind::Arrow => PySparkGroupAggKind::Arrow,
        };
        Ok(kind)
    }

    fn try_encode_pyspark_group_agg_kind(&self, kind: PySparkGroupAggKind) -> Result<i32> {
        let kind = match kind {
            PySparkGroupAggKind::Pandas => r#gen::PySparkGroupAggKind::Pandas,
            PySparkGroupAggKind::Arrow => r#gen::PySparkGroupAggKind::Arrow,
        };
        Ok(kind as i32)
    }

    fn try_decode_pyspark_map_iter_kind(&self, kind: i32) -> Result<PySparkMapIterKind> {
        let kind = r#gen::PySparkMapIterKind::try_from(kind)
            .map_err(|e| plan_datafusion_err!("failed to decode pyspark map iter kind: {e}"))?;
        let kind = match kind {
            r#gen::PySparkMapIterKind::Arrow => PySparkMapIterKind::Arrow,
            r#gen::PySparkMapIterKind::Pandas => PySparkMapIterKind::Pandas,
        };
        Ok(kind)
    }

    fn try_encode_pyspark_map_iter_kind(&self, kind: PySparkMapIterKind) -> Result<i32> {
        let kind = match kind {
            PySparkMapIterKind::Arrow => r#gen::PySparkMapIterKind::Arrow,
            PySparkMapIterKind::Pandas => r#gen::PySparkMapIterKind::Pandas,
        };
        Ok(kind as i32)
    }

    fn try_decode_partition_seed(&self, seed: i32) -> Result<PartitionSeed> {
        let seed = r#gen::PartitionSeed::try_from(seed)
            .map_err(|e| plan_datafusion_err!("failed to decode partition seed: {e}"))?;
        let seed = match seed {
            r#gen::PartitionSeed::Offset => PartitionSeed::Offset,
            r#gen::PartitionSeed::JavaRandom => PartitionSeed::JavaRandom,
        };
        Ok(seed)
    }

    fn try_encode_partition_seed(&self, seed: PartitionSeed) -> Result<i32> {
        let seed = match seed {
            PartitionSeed::Offset => r#gen::PartitionSeed::Offset,
            PartitionSeed::JavaRandom => r#gen::PartitionSeed::JavaRandom,
        };
        Ok(seed as i32)
    }

    fn try_decode_pyspark_udtf_kind(&self, kind: i32) -> Result<PySparkUdtfKind> {
        let kind = r#gen::PySparkUdtfKind::try_from(kind)
            .map_err(|e| plan_datafusion_err!("failed to decode pyspark UDTF kind: {e}"))?;
        let kind = match kind {
            r#gen::PySparkUdtfKind::Table => PySparkUdtfKind::Table,
            r#gen::PySparkUdtfKind::ArrowTable => PySparkUdtfKind::ArrowTable,
        };
        Ok(kind)
    }

    fn try_encode_pyspark_udtf_kind(&self, kind: PySparkUdtfKind) -> Result<i32> {
        let kind = match kind {
            PySparkUdtfKind::Table => r#gen::PySparkUdtfKind::Table,
            PySparkUdtfKind::ArrowTable => r#gen::PySparkUdtfKind::ArrowTable,
        };
        Ok(kind as i32)
    }

    fn try_decode_pyspark_udf_config(
        &self,
        config: &r#gen::PySparkUdfConfig,
    ) -> Result<PySparkUdfConfig> {
        let config = PySparkUdfConfig {
            session_timezone: config.session_timezone.clone(),
            pandas_window_bound_types: config.pandas_window_bound_types.clone(),
            pandas_grouped_map_assign_columns_by_name: config
                .pandas_grouped_map_assign_columns_by_name,
            pandas_convert_to_arrow_array_safely: config.pandas_convert_to_arrow_array_safely,
            arrow_max_records_per_batch: config.arrow_max_records_per_batch as usize,
            python_udf_pandas_conversion_enabled: config.python_udf_pandas_conversion_enabled,
            python_udtf_pandas_conversion_enabled: config.python_udtf_pandas_conversion_enabled,
            python_udf_pandas_int_to_decimal_coercion_enabled: config
                .python_udf_pandas_int_to_decimal_coercion_enabled,
            binary_as_bytes: config.binary_as_bytes,
            python_udf_pandas_prefer_int_extension_dtype: config
                .python_udf_pandas_prefer_int_extension_dtype,
            arrow_use_large_var_types: config.arrow_use_large_var_types,
        };
        Ok(config)
    }

    fn try_encode_pyspark_udf_config(
        &self,
        config: &PySparkUdfConfig,
    ) -> Result<r#gen::PySparkUdfConfig> {
        let config = r#gen::PySparkUdfConfig {
            session_timezone: config.session_timezone.clone(),
            pandas_window_bound_types: config.pandas_window_bound_types.clone(),
            pandas_grouped_map_assign_columns_by_name: config
                .pandas_grouped_map_assign_columns_by_name,
            pandas_convert_to_arrow_array_safely: config.pandas_convert_to_arrow_array_safely,
            arrow_max_records_per_batch: config.arrow_max_records_per_batch as u64,
            python_udf_pandas_conversion_enabled: config.python_udf_pandas_conversion_enabled,
            python_udtf_pandas_conversion_enabled: config.python_udtf_pandas_conversion_enabled,
            python_udf_pandas_int_to_decimal_coercion_enabled: config
                .python_udf_pandas_int_to_decimal_coercion_enabled,
            binary_as_bytes: config.binary_as_bytes,
            python_udf_pandas_prefer_int_extension_dtype: config
                .python_udf_pandas_prefer_int_extension_dtype,
            arrow_use_large_var_types: config.arrow_use_large_var_types,
        };
        Ok(config)
    }

    fn try_decode_file_compression_type(&self, variant: i32) -> Result<FileCompressionType> {
        Ok(self.try_decode_compression_type_variant(variant)?.into())
    }

    fn try_decode_compression_type_variant(&self, variant: i32) -> Result<CompressionTypeVariant> {
        let variant = r#gen::CompressionTypeVariant::try_from(variant)
            .map_err(|e| plan_datafusion_err!("failed to decode compression type variant: {e}"))?;
        let variant = match variant {
            r#gen::CompressionTypeVariant::Gzip => CompressionTypeVariant::GZIP,
            r#gen::CompressionTypeVariant::Bzip2 => CompressionTypeVariant::BZIP2,
            r#gen::CompressionTypeVariant::Xz => CompressionTypeVariant::XZ,
            r#gen::CompressionTypeVariant::Zstd => CompressionTypeVariant::ZSTD,
            r#gen::CompressionTypeVariant::Uncompressed => CompressionTypeVariant::UNCOMPRESSED,
        };
        Ok(variant)
    }

    fn try_encode_file_compression_type(
        &self,
        file_compression_type: FileCompressionType,
    ) -> Result<i32> {
        let variant: CompressionTypeVariant = file_compression_type.into();
        self.try_encode_compression_type_variant(variant)
    }

    fn try_encode_compression_type_variant(&self, variant: CompressionTypeVariant) -> Result<i32> {
        let variant = match variant {
            CompressionTypeVariant::GZIP => r#gen::CompressionTypeVariant::Gzip,
            CompressionTypeVariant::BZIP2 => r#gen::CompressionTypeVariant::Bzip2,
            CompressionTypeVariant::XZ => r#gen::CompressionTypeVariant::Xz,
            CompressionTypeVariant::ZSTD => r#gen::CompressionTypeVariant::Zstd,
            CompressionTypeVariant::UNCOMPRESSED => r#gen::CompressionTypeVariant::Uncompressed,
        };
        Ok(variant as i32)
    }

    fn try_decode_partitioning(
        &self,
        buf: &[u8],
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Partitioning> {
        let partitioning = try_decode_message(buf)?;
        parse_protobuf_partitioning(
            Some(&partitioning),
            &PhysicalPlanDecodeContext::new(ctx, self),
            schema,
            proto_converter,
        )?
        .ok_or_else(|| plan_datafusion_err!("no partitioning found"))
    }

    fn try_encode_partitioning(
        &self,
        partitioning: &Partitioning,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Vec<u8>> {
        let partitioning = serialize_partitioning(partitioning, self, proto_converter)?;
        try_encode_message(partitioning)
    }

    fn try_decode_data_type(&self, buf: &[u8]) -> Result<DataType> {
        let arrow_type = try_decode_message::<gen_datafusion_common::ArrowType>(buf)?;
        Ok((&arrow_type).try_into()?)
    }

    fn try_encode_data_type(&self, data_type: &DataType) -> Result<Vec<u8>> {
        try_encode_message::<gen_datafusion_common::ArrowType>(data_type.try_into()?)
    }

    fn try_decode_scalar_value(&self, buf: &[u8]) -> Result<ScalarValue> {
        let value = try_decode_message::<gen_datafusion_common::ScalarValue>(buf)?;
        Ok((&value).try_into()?)
    }

    fn try_encode_scalar_value(&self, value: &ScalarValue) -> Result<Vec<u8>> {
        try_encode_message::<gen_datafusion_common::ScalarValue>(value.try_into()?)
    }

    fn try_decode_statistics(&self, buf: &[u8]) -> Result<Statistics> {
        let statistics = try_decode_message::<gen_datafusion_common::Statistics>(buf)?;
        (&statistics).try_into()
    }

    fn try_encode_statistics(&self, statistics: &Statistics) -> Result<Vec<u8>> {
        try_encode_message::<gen_datafusion_common::Statistics>(statistics.into())
    }

    fn decode_catalog_file_commit(
        &self,
        commit: Option<r#gen::CatalogFileCommit>,
    ) -> Option<CatalogFileCommit> {
        commit.map(|commit| CatalogFileCommit {
            catalog_table: commit.catalog_table,
            table_url: commit.table_url,
            write_format: commit.write_format,
            write_options: commit
                .write_options
                .into_iter()
                .map(|opt| (opt.key, opt.value))
                .collect(),
            table_options: commit
                .table_options
                .into_iter()
                .map(|opt| (opt.key, opt.value))
                .collect(),
            is_existing_table: commit.is_existing_table,
            partition_columns: commit.partition_columns,
            static_partition: commit
                .static_partition
                .into_iter()
                .map(|item| item.value)
                .collect(),
            replace_table_json: commit.replace_table_json,
            path_glob_filter: commit.path_glob_filter,
        })
    }

    fn encode_catalog_file_commit(
        &self,
        commit: Option<&CatalogFileCommit>,
    ) -> Option<r#gen::CatalogFileCommit> {
        commit.map(|commit| r#gen::CatalogFileCommit {
            catalog_table: commit.catalog_table.clone(),
            table_url: commit.table_url.clone(),
            write_format: commit.write_format.clone(),
            write_options: commit
                .write_options
                .iter()
                .map(|(key, value)| r#gen::CatalogWriteOption {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
            table_options: commit
                .table_options
                .iter()
                .map(|(key, value)| r#gen::CatalogWriteOption {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
            is_existing_table: commit.is_existing_table,
            partition_columns: commit.partition_columns.clone(),
            static_partition: commit
                .static_partition
                .iter()
                .map(|value| r#gen::OptionalPartitionValue {
                    value: value.clone(),
                })
                .collect(),
            replace_table_json: commit.replace_table_json.clone(),
            path_glob_filter: commit.path_glob_filter.clone(),
        })
    }
}

fn try_decode_file_write_overwrite_mode(
    overwrite_mode: i32,
    overwrite_static_prefix: String,
    legacy_overwrite: bool,
) -> Result<FileWriteOverwriteMode> {
    match r#gen::FileWriteOverwriteMode::try_from(overwrite_mode)
        .map_err(|_| plan_datafusion_err!("invalid file write overwrite mode: {overwrite_mode}"))?
    {
        r#gen::FileWriteOverwriteMode::None if legacy_overwrite => Ok(FileWriteOverwriteMode::Full),
        r#gen::FileWriteOverwriteMode::None => Ok(FileWriteOverwriteMode::None),
        r#gen::FileWriteOverwriteMode::Full => Ok(FileWriteOverwriteMode::Full),
        r#gen::FileWriteOverwriteMode::Static => Ok(FileWriteOverwriteMode::Static {
            prefix: object_store::path::Path::parse(overwrite_static_prefix)
                .map_err(|e| plan_datafusion_err!("invalid static overwrite prefix: {e}"))?,
        }),
        r#gen::FileWriteOverwriteMode::Dynamic => Ok(FileWriteOverwriteMode::Dynamic),
    }
}

fn encode_file_write_overwrite_mode(mode: &FileWriteOverwriteMode) -> (i32, String) {
    match mode {
        FileWriteOverwriteMode::None => (r#gen::FileWriteOverwriteMode::None as i32, String::new()),
        FileWriteOverwriteMode::Full => (r#gen::FileWriteOverwriteMode::Full as i32, String::new()),
        FileWriteOverwriteMode::Static { prefix } => (
            r#gen::FileWriteOverwriteMode::Static as i32,
            prefix.to_string(),
        ),
        FileWriteOverwriteMode::Dynamic => {
            (r#gen::FileWriteOverwriteMode::Dynamic as i32, String::new())
        }
    }
}

/// Stage metadata can infer constants from scalar predicates in the producer.
/// The consumer receives the materialized rows and has no access to that scalar scope.
fn uses_stage_scalar(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|part| Ok(part.is::<ScalarSubqueryExpr>()))
        .unwrap_or(true)
}

fn encode_range_sample_options(options: &RangeSampleOptions) -> r#gen::RangeSampleOptions {
    r#gen::RangeSampleOptions {
        sort_options: options
            .sort_options
            .iter()
            .map(|x| r#gen::SortOptions {
                descending: x.descending,
                nulls_first: x.nulls_first,
            })
            .collect(),
        num_partitions: options.num_partitions as u64,
        sample_size: options.sample_size,
        partition_sample_size: options.partition_sample_size as u64,
    }
}

fn decode_range_sample_options(
    options: Option<r#gen::RangeSampleOptions>,
) -> Result<RangeSampleOptions> {
    let Some(options) = options else {
        return plan_err!("range sample options are missing");
    };
    Ok(RangeSampleOptions {
        sort_options: options
            .sort_options
            .into_iter()
            .map(|x| SortOptions {
                descending: x.descending,
                nulls_first: x.nulls_first,
            })
            .collect(),
        num_partitions: usize::try_from(options.num_partitions)
            .map_err(|e| plan_datafusion_err!("{e}"))?,
        sample_size: options.sample_size,
        partition_sample_size: usize::try_from(options.partition_sample_size)
            .map_err(|e| plan_datafusion_err!("{e}"))?,
    })
}

fn encode_file_temporal_options(
    opts: &FileTemporalOptions,
) -> Option<r#gen::FileTemporalOptionsNode> {
    (!opts.is_empty()).then(|| r#gen::FileTemporalOptionsNode {
        time_zone: opts.time_zone.clone(),
        date_format: opts.date_format.clone(),
        timestamp_format: opts.timestamp_format.clone(),
        timestamp_ntz_format: opts.timestamp_ntz_format.clone(),
        time_format: opts.time_format.clone(),
    })
}

fn decode_file_temporal_options(
    node: Option<r#gen::FileTemporalOptionsNode>,
) -> FileTemporalOptions {
    node.map_or_else(FileTemporalOptions::default, |n| FileTemporalOptions {
        time_zone: n.time_zone,
        date_format: n.date_format,
        timestamp_format: n.timestamp_format,
        timestamp_ntz_format: n.timestamp_ntz_format,
        time_format: n.time_format,
    })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
    use datafusion::arrow::datatypes::{Schema, SchemaRef};
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::functions::datetime::date_part::DatePartFunc;
    use datafusion::functions::datetime::date_trunc::DateTruncFunc;
    use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion::physical_expr::HigherOrderFunctionExpr;
    use datafusion::physical_expr_common::physical_expr::proto_decode::PhysicalExprDecode;
    use datafusion::physical_expr_common::physical_expr::proto_encode::PhysicalExprEncode;
    use datafusion_proto::protobuf::PhysicalExprNode;
    use sail_common_datafusion::uuid::UuidCast;

    use super::*;

    struct UnusedPhysicalExprCodecContext;

    impl PhysicalExprDecode for UnusedPhysicalExprCodecContext {
        fn decode(
            &self,
            _node: &PhysicalExprNode,
            _schema: &Schema,
        ) -> Result<Arc<dyn PhysicalExpr>> {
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
        let context = TaskContext::default();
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
        for reads_target_table in [false, true] {
            let commit = DeltaCommitContext {
                identity_columns_to_track: vec!["positive".into()],
                identity_writer_partitions: Some(19),
                reads_target_table,
                rearrange_only: !reads_target_table,
                ..Default::default()
            };
            let decoded = codec.try_decode_delta_commit_context(
                &codec.try_encode_delta_commit_context(&commit)?,
            )?;
            assert_eq!(
                decoded.identity_columns_to_track,
                commit.identity_columns_to_track
            );
            assert_eq!(decoded.identity_writer_partitions, Some(19));
            assert_eq!(decoded.reads_target_table, reads_target_table);
            assert_eq!(decoded.rearrange_only, commit.rearrange_only);
        }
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
        let decoded = round_trip_udaf(AggregateUDF::from(Avg::new()))?;
        assert!(decoded.inner().is::<Avg>());
        assert_eq!(decoded.name(), "avg");
        for (operation, name) in [
            (BitwiseOperationType::And, "bit_and"),
            (BitwiseOperationType::Or, "bit_or"),
            (BitwiseOperationType::Xor, "bit_xor"),
        ] {
            let decoded = round_trip_udaf(AggregateUDF::from(BitwiseOperation::new(operation)))?;
            assert!(decoded.inner().is::<BitwiseOperation>());
            assert_eq!(decoded.name(), name);
        }
        let decoded = round_trip_udaf(AggregateUDF::from(BoolAnd::new()))?;
        assert!(decoded.inner().is::<BoolAnd>());
        assert_eq!(decoded.name(), "bool_and");
        let decoded = round_trip_udaf(AggregateUDF::from(BoolOr::new()))?;
        assert!(decoded.inner().is::<BoolOr>());
        assert_eq!(decoded.name(), "bool_or");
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
    fn test_round_trip_sketch_udafs() -> Result<()> {
        let decoded = round_trip_udaf(AggregateUDF::from(CountMinSketch::new()))?;
        let cms = decoded
            .inner()
            .downcast_ref::<CountMinSketch>()
            .ok_or_else(|| plan_datafusion_err!("decoded UDAF is not CountMinSketch"))?;
        assert_eq!(cms.config(), None);

        let decoded = round_trip_udaf(AggregateUDF::from(CountMinSketch::with_config(
            0.1, 0.95, 42,
        )))?;
        let cms = decoded
            .inner()
            .downcast_ref::<CountMinSketch>()
            .ok_or_else(|| plan_datafusion_err!("decoded UDAF is not CountMinSketch"))?;
        let cfg = cms
            .config()
            .ok_or_else(|| plan_datafusion_err!("expected bound CountMinSketch config"))?;
        assert_eq!(cfg.eps(), 0.1);
        assert_eq!(cfg.confidence(), 0.95);
        assert_eq!(cfg.seed(), 42);

        let decoded = round_trip_udaf(AggregateUDF::from(HllSketchAgg::new()))?;
        let hll = decoded
            .inner()
            .downcast_ref::<HllSketchAgg>()
            .ok_or_else(|| plan_datafusion_err!("decoded UDAF is not HllSketchAgg"))?;
        assert_eq!(hll.lg_config_k(), None);

        let decoded = round_trip_udaf(AggregateUDF::from(HllSketchAgg::with_lg_config_k(14)))?;
        let hll = decoded
            .inner()
            .downcast_ref::<HllSketchAgg>()
            .ok_or_else(|| plan_datafusion_err!("decoded UDAF is not HllSketchAgg"))?;
        assert_eq!(hll.lg_config_k(), Some(14));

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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let runner =
            IcebergRewriteExec::try_new_with_progress(Arc::new(scan), assignments.clone(), true)?;
        let bytes = try_encode_physical_plan(&codec, Arc::new(runner))?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let runner = decoded
            .downcast_ref::<IcebergRewriteExec>()
            .ok_or_else(|| plan_datafusion_err!("expected rewrite runner"))?;
        assert!(runner.partial_progress());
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let implementation: Arc<dyn ExecutionPlan> =
            Arc::new(IcebergProcedureExec::try_new_from_serialized(
                call.clone(),
                "",
                "",
                "",
                r#"{"Constant":true}"#,
                None,
            )?);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(LakeProcedureExec::try_new(
            call.clone(),
            implementation,
            LakeProcedureRootPlacement::Distributed,
        )?);

        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let decoded = decoded
            .downcast_ref::<LakeProcedureExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a LakeProcedureExec"))?;

        assert_eq!(decoded.call(), &call);
        assert_eq!(decoded.schema(), procedure.schema());
        let decoded_inner = decoded
            .input()
            .downcast_ref::<IcebergProcedureExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded inner is not IcebergProcedureExec"))?;
        assert_eq!(
            decoded_inner.serialized_predicate()?,
            r#"{"Constant":true}"#
        );
        assert_eq!(
            decoded.root_placement(),
            LakeProcedureRootPlacement::Distributed
        );

        let mut different_call = call.clone();
        different_call.invocation_id =
            LakeProcedureInvocationId("different-invocation".to_string());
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
    fn test_round_trip_iceberg_table_stats_exec_and_procedure() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::empty::EmptyExec;
        use sail_common_datafusion::lakeprocedure::{
            LakeProcedure, LakeProcedureAccess, LakeProcedureCall, LakeProcedureInvocation,
            LakeProcedureInvocationId, LakeProcedureRootPlacement, LakeProcedureTarget,
        };
        use sail_iceberg::physical_plan::{
            IcebergProcedureExec, IcebergTableStatsExec, TableStatsColumnSpec, TableStatsPlan,
        };
        use sail_iceberg::spec::PrimitiveType;

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let scan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(input_schema));
        let columns = vec![
            TableStatsColumnSpec {
                root_column: "id".to_string(),
                nested_path: vec![],
                field_id: 1,
                primitive: PrimitiveType::Long,
            },
            TableStatsColumnSpec {
                root_column: "name".to_string(),
                nested_path: vec![],
                field_id: 2,
                primitive: PrimitiveType::String,
            },
        ];
        let stats_exec: Arc<dyn ExecutionPlan> =
            Arc::new(IcebergTableStatsExec::try_new(scan, columns.clone())?);

        let procedure = LakeProcedure {
            name: "compute_table_stats".to_string(),
            parameters: vec![],
            output: vec![],
            access: LakeProcedureAccess::MetadataCommit,
            target: LakeProcedureTarget::Catalog,
        };
        let call = LakeProcedureCall {
            invocation_id: LakeProcedureInvocationId("stats-1".to_string()),
            catalog: "test".to_string(),
            namespace: vec!["system".to_string()],
            lake_source: "iceberg".to_string(),
            target: None,
            invocation: LakeProcedureInvocation {
                procedure,
                arguments: vec![],
            },
        };
        let table_stats_plan = TableStatsPlan {
            snapshot_id: 42,
            sequence_number: 7,
            field_ids: vec![1, 2],
        };
        let table_stats_json = serde_json::to_string(&table_stats_plan)
            .map_err(|e| plan_datafusion_err!("encode table stats plan: {e}"))?;
        let implementation: Arc<dyn ExecutionPlan> =
            Arc::new(IcebergProcedureExec::try_new_from_serialized(
                call.clone(),
                "",
                "",
                &table_stats_json,
                "",
                Some(stats_exec),
            )?);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(LakeProcedureExec::try_new(
            call,
            implementation,
            LakeProcedureRootPlacement::Coordinator,
        )?);

        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let decoded = decoded
            .downcast_ref::<LakeProcedureExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not LakeProcedureExec"))?;
        let decoded_proc = decoded
            .input()
            .downcast_ref::<IcebergProcedureExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded inner is not IcebergProcedureExec"))?;
        assert_eq!(decoded_proc.serialized_table_stats()?, table_stats_json);
        let decoded_stats = decoded_proc
            .input()
            .and_then(|input| input.downcast_ref::<IcebergTableStatsExec>())
            .ok_or_else(|| plan_datafusion_err!("decoded input is not IcebergTableStatsExec"))?;
        assert_eq!(decoded_stats.columns(), columns.as_slice());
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
                "table-1".to_string(),
                42,
                schema.clone(),
                schema,
                Default::default(),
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
            zorder_columns: vec![],
            clustering_columns: vec!["id".to_string()],
        };
        let maintenance = DeltaMaintenanceExec::try_new(call.clone(), Default::default(), None)?
            .with_optimize(rewrite, plan)?;
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, Arc::new(maintenance))?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        assert_eq!(scan.table_id(), "table-1");
        assert_eq!(scan.version(), 42);
        assert_eq!(scan.properties().output_partitioning().partition_count(), 4);
        assert_eq!(scan.benefits_from_input_partitioning(), vec![false]);
        Ok(())
    }

    #[test]
    fn test_round_trip_delta_scan_by_adds_preserves_metadata_and_row_tracking() -> Result<()> {
        use datafusion::physical_plan::empty::EmptyExec;

        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let table_url = Url::parse("file:///tmp/delta-row-tracking")
            .map_err(|e| plan_datafusion_err!("invalid test table URL: {e}"))?;
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("value", DataType::Utf8, true),
        ]));
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new(
                "_metadata",
                DataType::Struct(
                    vec![
                        Field::new("file_path", DataType::Utf8, false),
                        Field::new("file_block_start", DataType::Int64, false),
                        Field::new("row_id", DataType::Int64, false),
                        Field::new("row_commit_version", DataType::Int64, false),
                    ]
                    .into(),
                ),
                false,
            ),
        ]));
        let config_json = serde_json::json!({
            "file_metadata": ["Path", "BlockStart", "RowId", "RowCommitVersion"],
            "file_column_name": null,
            "row_index_column_name": null,
            "hash_partition_files": false,
            "wrap_partition_values": true,
            "enable_parquet_pushdown": true,
            "schema": null,
            "commit_version_column_name": null,
            "commit_timestamp_column_name": null,
            "delta_log_replay_strategy": "auto",
            "metadata_aggregate": null,
            "row_tracking_columns": {
                "row_id": "_row-id-col-abc",
                "commit_version": "_row-commit-version-col-def",
                "base_row_id": "__sail_delta_rt_base_row_id",
                "default_commit_version": "__sail_delta_rt_default_commit_version",
                "row_index": "__sail_delta_rt_row_index",
                "file_constants": "_metadata"
            }
        });
        let scan_config: sail_delta_lake::datasource::DeltaScanConfig =
            serde_json::from_value(config_json)
                .map_err(|e| plan_datafusion_err!("failed to construct DeltaScanConfig: {e}"))?;
        let expected_config_json = serde_json::to_value(&scan_config).map_err(|e| {
            plan_datafusion_err!("failed to serialize expected DeltaScanConfig: {e}")
        })?;

        let plan = Arc::new(DeltaScanByAddsExec::new(
            input,
            table_url.clone(),
            "table-rt".to_string(),
            7,
            table_schema,
            output_schema.clone(),
            scan_config,
            Some(vec![0, 2]),
            Some(10),
            None,
            None,
        ));

        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let scan = decoded
            .downcast_ref::<DeltaScanByAddsExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not DeltaScanByAddsExec"))?;

        assert_eq!(scan.table_url(), &table_url);
        assert_eq!(scan.table_id(), "table-rt");
        assert_eq!(scan.version(), 7);
        assert_eq!(scan.output_schema(), &output_schema);
        assert_eq!(scan.projection(), Some([0, 2].as_slice()));
        assert_eq!(scan.limit(), Some(10));
        let actual_config_json = serde_json::to_value(scan.scan_config()).map_err(|e| {
            plan_datafusion_err!("failed to serialize decoded DeltaScanConfig: {e}")
        })?;
        assert_eq!(actual_config_json, expected_config_json);
        assert_eq!(
            actual_config_json["file_metadata"],
            serde_json::json!(["Path", "BlockStart", "RowId", "RowCommitVersion"])
        );
        assert_eq!(
            actual_config_json["row_tracking_columns"]["row_id"],
            serde_json::json!("_row-id-col-abc")
        );
        assert_eq!(
            actual_config_json["row_tracking_columns"]["commit_version"],
            serde_json::json!("_row-commit-version-col-def")
        );
        Ok(())
    }

    #[test]
    fn test_round_trip_delta_scan_by_adds_pushdown_filter_uses_table_schema() -> Result<()> {
        use datafusion::physical_expr::expressions::{InListExpr, Literal};
        use datafusion::physical_plan::empty::EmptyExec;

        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let table_url = Url::parse("file:///tmp/delta-pushdown")
            .map_err(|e| plan_datafusion_err!("invalid test table URL: {e}"))?;
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("grp", DataType::Int64, true),
            Field::new("val", DataType::Utf8, true),
        ]));
        let metadata_field = Field::new(
            "_metadata",
            DataType::Struct(
                vec![
                    Field::new("row_id", DataType::Int64, false),
                    Field::new("row_commit_version", DataType::Int64, false),
                ]
                .into(),
            ),
            false,
        );
        let utf8_literals = |values: &[&str]| -> Vec<Arc<dyn PhysicalExpr>> {
            values
                .iter()
                .map(|value| {
                    Arc::new(Literal::new(ScalarValue::Utf8(Some((*value).to_string()))))
                        as Arc<dyn PhysicalExpr>
                })
                .collect()
        };
        let i64_literals = |values: &[i64]| -> Vec<Arc<dyn PhysicalExpr>> {
            values
                .iter()
                .map(|value| {
                    Arc::new(Literal::new(ScalarValue::Int64(Some(*value))))
                        as Arc<dyn PhysicalExpr>
                })
                .collect()
        };

        let codec = RemoteExecutionCodec;

        // 1. Filter column index exceeds narrowed output_schema length, with input_file_projection
        //    still bound to output_schema.
        let narrowed_output_schema = Arc::new(Schema::new(vec![
            Field::new("val", DataType::Utf8, true),
            metadata_field.clone(),
        ]));
        let val_in_filter: Arc<dyn PhysicalExpr> = Arc::new(InListExpr::try_new(
            Arc::new(Column::new("val", 2)),
            utf8_literals(&["a", "b", "c", "d"]),
            false,
            table_schema.as_ref(),
        )?);
        let input_file_projection = ProjectionExprs::new(vec![
            ProjectionExpr::new(Arc::new(Column::new("_metadata", 1)), "_metadata"),
            ProjectionExpr::new(Arc::new(Column::new("val", 0)), "val"),
        ]);
        let plan = Arc::new(
            DeltaScanByAddsExec::new(
                Arc::clone(&input),
                table_url.clone(),
                "table-pd-1".to_string(),
                1,
                Arc::clone(&table_schema),
                Arc::clone(&narrowed_output_schema),
                sail_delta_lake::datasource::DeltaScanConfig::default(),
                Some(vec![2, 3]),
                None,
                Some(Arc::clone(&val_in_filter)),
                None,
            )
            .with_input_file_projection(Some(input_file_projection.clone()))?,
        );
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let scan = decoded
            .downcast_ref::<DeltaScanByAddsExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not DeltaScanByAddsExec"))?;
        let decoded_filter = scan
            .pushdown_filter()
            .ok_or_else(|| plan_datafusion_err!("expected pushdown_filter"))?;
        assert!(decoded_filter.eq(&val_in_filter));
        let in_list = decoded_filter
            .downcast_ref::<InListExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected InListExpr"))?;
        let col = in_list
            .expr()
            .downcast_ref::<Column>()
            .ok_or_else(|| plan_datafusion_err!("expected Column"))?;
        assert_eq!(col.name(), "val");
        assert_eq!(col.index(), 2);
        assert!(!in_list.negated());
        assert_eq!(in_list.list().len(), 4);
        assert_eq!(scan.scan_output_schema(), &narrowed_output_schema);
        let decoded_proj = scan
            .input_file_projection()
            .ok_or_else(|| plan_datafusion_err!("expected input_file_projection"))?;
        assert_eq!(decoded_proj.iter().count(), 2);
        assert_eq!(
            scan.output_schema()
                .fields()
                .iter()
                .map(|f| f.name())
                .collect::<Vec<_>>(),
            vec!["_metadata", "val"]
        );

        // 2. Filter column index collides in-bounds with a different output_schema column type
        //    (index 2 = _metadata Struct for physical column name, index 1 = val Utf8 for grp Int64).
        let reordered_output_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("val", DataType::Utf8, true),
            metadata_field.clone(),
        ]));
        let phys_val_not_in_filter: Arc<dyn PhysicalExpr> = Arc::new(InListExpr::try_new(
            Arc::new(Column::new("col-val-phys", 2)),
            utf8_literals(&["w", "x", "y", "z"]),
            true,
            table_schema.as_ref(),
        )?);
        let grp_in_filter: Arc<dyn PhysicalExpr> = Arc::new(InListExpr::try_new(
            Arc::new(Column::new("grp", 1)),
            i64_literals(&[10, 20, 30, 40]),
            false,
            table_schema.as_ref(),
        )?);
        for (filter, expected_name, expected_index, expected_negated) in [
            (phys_val_not_in_filter, "col-val-phys", 2, true),
            (grp_in_filter, "grp", 1, false),
        ] {
            let plan = Arc::new(DeltaScanByAddsExec::new(
                Arc::clone(&input),
                table_url.clone(),
                "table-pd-2".to_string(),
                2,
                Arc::clone(&table_schema),
                Arc::clone(&reordered_output_schema),
                sail_delta_lake::datasource::DeltaScanConfig::default(),
                Some(vec![0, 2, 3]),
                None,
                Some(Arc::clone(&filter)),
                None,
            ));
            let bytes = try_encode_physical_plan(&codec, plan)?;
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
            let scan = decoded
                .downcast_ref::<DeltaScanByAddsExec>()
                .ok_or_else(|| plan_datafusion_err!("decoded plan is not DeltaScanByAddsExec"))?;
            let decoded_filter = scan
                .pushdown_filter()
                .ok_or_else(|| plan_datafusion_err!("expected pushdown_filter"))?;
            assert!(decoded_filter.eq(&filter));
            let in_list = decoded_filter
                .downcast_ref::<InListExpr>()
                .ok_or_else(|| plan_datafusion_err!("expected InListExpr"))?;
            let col = in_list
                .expr()
                .downcast_ref::<Column>()
                .ok_or_else(|| plan_datafusion_err!("expected Column"))?;
            assert_eq!(col.name(), expected_name);
            assert_eq!(col.index(), expected_index);
            assert_eq!(in_list.negated(), expected_negated);
        }

        // 3. Reordered scan_config.schema (e.g. catalog/explicit read schema differing from snapshot
        //    column order) binds pushdown_filter against scan_config.schema indices.
        let requested_schema = Arc::new(Schema::new(vec![
            Field::new("val", DataType::Utf8, true),
            Field::new("grp", DataType::Int64, true),
            Field::new("id", DataType::Int64, true),
        ]));
        let id_only_output_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            metadata_field,
        ]));
        let requested_val_filter: Arc<dyn PhysicalExpr> = Arc::new(InListExpr::try_new(
            Arc::new(Column::new("val", 0)),
            utf8_literals(&["a", "b", "c", "d"]),
            false,
            requested_schema.as_ref(),
        )?);
        let mut requested_scan_config = sail_delta_lake::datasource::DeltaScanConfig::default();
        requested_scan_config.schema = Some(Arc::clone(&requested_schema));
        let plan = Arc::new(DeltaScanByAddsExec::new(
            Arc::clone(&input),
            table_url.clone(),
            "table-pd-3".to_string(),
            3,
            Arc::clone(&table_schema),
            id_only_output_schema,
            requested_scan_config,
            Some(vec![2, 3]),
            None,
            Some(Arc::clone(&requested_val_filter)),
            None,
        ));
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let scan = decoded
            .downcast_ref::<DeltaScanByAddsExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not DeltaScanByAddsExec"))?;
        let decoded_filter = scan
            .pushdown_filter()
            .ok_or_else(|| plan_datafusion_err!("expected pushdown_filter"))?;
        assert!(decoded_filter.eq(&requested_val_filter));
        let in_list = decoded_filter
            .downcast_ref::<InListExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected InListExpr"))?;
        let col = in_list
            .expr()
            .downcast_ref::<Column>()
            .ok_or_else(|| plan_datafusion_err!("expected Column"))?;
        assert_eq!(col.name(), "val");
        assert_eq!(col.index(), 0);

        // 4. Virtual file/row-index columns configured (e.g. DV delete scan) still decode
        //    pushdown_filter against table_schema indices.
        let dv_output_schema = Arc::new(Schema::new(vec![
            Field::new("val", DataType::Utf8, true),
            Field::new("__sail_file_path", DataType::Utf8, true),
            Field::new("__sail_merge_row_index", DataType::Int64, false),
        ]));
        let mut dv_scan_config = sail_delta_lake::datasource::DeltaScanConfig::default();
        dv_scan_config.file_column_name = Some("__sail_file_path".to_string());
        dv_scan_config.row_index_column_name = Some("__sail_merge_row_index".to_string());
        let plan = Arc::new(DeltaScanByAddsExec::new(
            input,
            table_url,
            "table-pd-4".to_string(),
            4,
            table_schema,
            dv_output_schema,
            dv_scan_config,
            Some(vec![2, 3, 4]),
            None,
            Some(Arc::clone(&val_in_filter)),
            None,
        ));
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let scan = decoded
            .downcast_ref::<DeltaScanByAddsExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not DeltaScanByAddsExec"))?;
        let decoded_filter = scan
            .pushdown_filter()
            .ok_or_else(|| plan_datafusion_err!("expected pushdown_filter"))?;
        assert!(decoded_filter.eq(&val_in_filter));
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
                    7,
                    None,
                    None,
                ),
            )?);

            let bytes = try_encode_physical_plan(&codec, plan)?;
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
            let writer = decoded
                .downcast_ref::<DeletionVectorRowsWriterExec>()
                .ok_or_else(|| {
                    plan_datafusion_err!("decoded plan is not DeletionVectorRowsWriterExec")
                })?;
            assert_eq!(writer.operation_mode(), operation_mode);
            assert_eq!(writer.random_prefix_length(), 7);
        }
        Ok(())
    }

    #[test]
    fn test_decode_deletion_vector_rows_writer_rejects_missing_operation_mode() {
        assert!(RemoteExecutionCodec::try_decode_deletion_vector_row_operation_mode(0).is_err());
        assert!(
            RemoteExecutionCodec::try_decode_deletion_vector_row_operation_mode(i32::MAX).is_err()
        );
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
        let static_term: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::clone(&static_schema)));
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let file_scan =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), metadata_source)
                .with_file_groups(vec![FileGroup::from(vec![])])
                .build();
        let scan = DataSourceExec::new(Arc::new(file_scan));
        let expected_schema = scan.schema();
        let plan = Arc::new(RemoteDataSourceExec::new(&scan)) as Arc<dyn ExecutionPlan>;

        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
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
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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

        let Err(invalid) =
            RemoteExecutionCodec::try_decode_partitioned_top_k_window_fn_kind(i32::MAX)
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
            delete_granularity: Some("file".to_string()),
            target_delete_file_size_bytes: Some(4096),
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let writer = decoded
            .downcast_ref::<IcebergWriterExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergWriterExec"))?;

        assert_eq!(
            writer.options().snapshot_properties,
            expected_snapshot_properties
        );
        assert_eq!(writer.options().delete_granularity.as_deref(), Some("file"));
        assert_eq!(writer.options().target_delete_file_size_bytes, Some(4096));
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
    fn test_round_trip_iceberg_merge_on_read_delete_options() -> Result<()> {
        use std::collections::HashMap;

        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::physical_plan::empty::EmptyExec;
        use sail_common_datafusion::datasource::{
            MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, OPERATION_COLUMN, RowLevelWriteMode,
        };
        use sail_iceberg::physical_plan::IcebergBaseWriteContext;
        use sail_iceberg::spec::FormatVersion;

        let data_schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new(MERGE_FILE_COLUMN, DataType::Utf8, true),
            Field::new(MERGE_ROW_INDEX_COLUMN, DataType::Int64, true),
            Field::new(OPERATION_COLUMN, DataType::Int32, false),
        ]));
        let table_url = Url::parse("file:///tmp/iceberg-mor-codec/")
            .map_err(|error| plan_datafusion_err!("{error}"))?;
        let options = IcebergWriterExecOptions {
            delete_granularity: Some("file".to_string()),
            target_delete_file_size_bytes: Some(4096),
            ..Default::default()
        };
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
            properties: HashMap::from([
                (
                    "write.delete.granularity".to_string(),
                    "partition".to_string(),
                ),
                (
                    "write.delete.target-file-size-bytes".to_string(),
                    "67108864".to_string(),
                ),
            ]),
            last_column_id: 1,
            current_schema_id: 0,
            last_partition_id: 999,
            current_snapshot_id: Some(42),
        });
        let plan: Arc<dyn ExecutionPlan> = Arc::new(IcebergWriterExec::new_merge(
            Arc::new(EmptyExec::new(input_schema)),
            table_url,
            vec![],
            PhysicalSinkMode::Append,
            true,
            options,
            write_context,
        )?);

        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let writer = decoded
            .downcast_ref::<IcebergWriterExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergWriterExec"))?;

        assert_eq!(
            writer.row_level_mode(),
            Some(RowLevelWriteMode::MergeOnRead)
        );
        assert_eq!(writer.options().delete_granularity.as_deref(), Some("file"));
        assert_eq!(writer.options().target_delete_file_size_bytes, Some(4096));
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
                comment: None,
                location: "file:///tmp/replacement-codec/".into(),
                format: "iceberg".into(),
                partition_by: vec![CatalogPartitionField { column: "id".into(), transform: Some(PartitionTransform::Identity) }],
                sort_by: vec![], cluster_by: None, properties: vec![("owner".into(), "test".into())],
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
        for existing in [true, false] {
            use sail_common_datafusion::catalog::*;
            let mut cas = replacement.clone();
            cas.catalog.existing = existing;
            cas.catalog.require_existing = existing;
            cas.base_metadata_file =
                existing.then(|| "tmp/replacement-codec/metadata/00001-base.metadata.json".into());
            if !existing {
                cas.metadata.snapshots.clear();
                cas.metadata.snapshot_log.clear();
                cas.metadata.metadata_log.clear();
                cas.metadata.refs.clear();
            }
            let execution = LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("hms".into()),
                cas.catalog.catalog_table.clone(),
                CatalogTableIdentity {
                    table_id: None,
                    table_uri: Some(cas.metadata.location.clone()),
                },
                LakehouseOperation::Write,
                LakehouseFormat::Iceberg,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::External,
                    pointer: MetadataPointerAuthority::CatalogPropertyCas,
                    commit: CommitAuthority::IcebergMetadataLocationCas,
                },
                ScanAuthority::ClientLakeSource,
            );
            cas.catalog.authority = ReplacementAuthority::IcebergMetadataLocationCas {
                ignore_if_exists: false,
                metadata_location: existing.then(|| {
                    "file:///tmp/replacement-codec/metadata/00001-base.metadata.json".into()
                }),
                execution,
            };
            cases.push(cas);
        }
        for replacement in cases {
            let expected =
                serde_json::to_value(&replacement).map_err(|e| plan_datafusion_err!("{e}"))?;
            assert_ne!(
                replacement.catalog.properties,
                replacement.catalog.property_updates
            );
            let serde_round_trip: IcebergTableReplacement =
                serde_json::from_value(expected.clone())
                    .map_err(|e| plan_datafusion_err!("{e}"))?;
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
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
    fn delta_replacement_round_trip_preserves_authority_and_metadata() -> Result<()> {
        use datafusion::physical_plan::empty::EmptyExec;
        use sail_common_datafusion::catalog::{
            CatalogPartitionField, CatalogProviderId, CatalogTableIdentity, CommitAuthority,
            LakehouseAuthority, LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
            MetadataPointerAuthority, PartitionTransform, ReplacementAuthority, ScanAuthority,
            TableLifecycle, TableReplacement,
        };
        use sail_common_datafusion::datasource::PhysicalSinkMode;

        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let url = Url::parse("file:///tmp/delta-replacement-codec/")
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        let base_columns = vec![(
            "id".into(),
            DataType::Int64,
            false,
            std::collections::BTreeMap::from([("comment".into(), "primary id".into())]),
        )];
        let execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("hms".into()),
            vec!["hms".into(), "db".into(), "events".into()],
            CatalogTableIdentity {
                table_id: Some("42".into()),
                table_uri: Some(url.to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogRegistered {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::StorageDiscovery,
                commit: CommitAuthority::Filesystem,
            },
            ScanAuthority::ClientLakeSource,
        );
        let cases = vec![
            TableReplacement {
                migration_backup: None,
                catalog_table: vec!["memory".into(), "default".into(), "events".into()],
                authority: ReplacementAuthority::Path {
                    catalog_generation: 1,
                    database_generation: 2,
                    table_generation: 3,
                },
                require_existing: true,
                existing: true,
                columns: base_columns.clone(),
                comment: Some("table comment".into()),
                location: url.to_string(),
                format: "delta".into(),
                partition_by: vec![CatalogPartitionField {
                    column: "id".into(),
                    transform: Some(PartitionTransform::Identity),
                }],
                sort_by: vec![],
                cluster_by: Some(vec![vec!["id".into()]]),
                properties: vec![("custom.a".into(), "1".into())],
                property_updates: vec![("custom.b".into(), "2".into())],
                is_external: true,
            },
            TableReplacement {
                migration_backup: None,
                catalog_table: vec!["hms".into(), "db".into(), "events".into()],
                authority: ReplacementAuthority::DeltaCatalogMetadataSync {
                    expected_version: Some("v7".into()),
                    execution,
                },
                require_existing: false,
                existing: true,
                columns: base_columns,
                comment: None,
                location: url.to_string(),
                format: "delta".into(),
                partition_by: vec![],
                sort_by: vec![],
                cluster_by: None,
                properties: vec![],
                property_updates: vec![("delta.enableDeletionVectors".into(), "true".into())],
                is_external: false,
            },
        ];

        let codec = RemoteExecutionCodec;
        for replacement in cases {
            let plan = DeltaCommitExec::new(
                Arc::clone(&input),
                url.clone(),
                vec![],
                true,
                Arc::new(Schema::empty()),
                PhysicalSinkMode::Overwrite,
                None,
                Default::default(),
                None,
            )
            .with_table_replacement(Some(replacement.clone()));
            let bytes = try_encode_physical_plan(&codec, Arc::new(plan))?;
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
            let commit = decoded
                .downcast_ref::<DeltaCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("decoded plan is not a DeltaCommitExec"))?;
            assert_eq!(commit.table_replacement(), Some(&replacement));
        }
        Ok(())
    }

    #[test]
    fn delta_staged_create_round_trips_proto() -> Result<()> {
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};

        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let url = Url::parse("file:///tmp/delta-staged-create-codec/")
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        let codec = RemoteExecutionCodec;
        for staging_context in [Some("v1".into()), Some("preview".into()), None] {
            let staged = DeltaStagedCreate {
                catalog_table: vec!["catalog".into(), "schema".into(), "table".into()],
                location: "s3://bucket/warehouse/staged".into(),
                staging_table_id: "12345678-1234-1234-1234-123456789abc".into(),
                staging_context,
                comment: Some("staged table".into()),
                ignore_if_exists: true,
            };
            let plan: Arc<dyn ExecutionPlan> = Arc::new(
                DeltaCommitExec::new(
                    input.clone(),
                    url.clone(),
                    vec![],
                    false,
                    input.schema(),
                    PhysicalSinkMode::IgnoreIfExists,
                    None,
                    DeltaCommitContext::default(),
                    None,
                )
                .with_staged_create(Some(staged.clone())),
            );
            let rebuilt = plan.replace_children(
                vec![input.clone()],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            let bytes = try_encode_physical_plan(&codec, rebuilt)?;
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
            let commit = decoded
                .downcast_ref::<DeltaCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("decoded plan is not a DeltaCommitExec"))?;
            assert_eq!(commit.staged_create(), Some(&staged));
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
                let input: Arc<dyn ExecutionPlan> =
                    Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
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
                let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
                let commit = decoded.downcast_ref::<IcebergCommitExec>().ok_or_else(|| {
                    plan_datafusion_err!("decoded plan is not an IcebergCommitExec")
                })?;
                assert_eq!(commit.expected_snapshot_id(), expected_snapshot_id);
                assert_eq!(commit.snapshot_update_kind(), kind);
                assert_eq!(commit.dynamic_partition_overwrite(), dynamic);
                assert_eq!(commit.removed_data_file_paths(), &["data/old.parquet"]);
            }
        }
        // Also verify overwrite_filter round-trips cleanly.
        let overwrite_filter = sail_iceberg::operations::conflict::OverwriteFilter::from_json(
            r#"{"predicate":{"Leaf":{"id":2,"primitive":"string","operation":{"Eq":{"String":"p1"}},"nested":false}}}"#,
        )?;
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            IcebergCommitExec::new(
                input,
                Url::parse("file:///tmp/iceberg-commit-codec-filter/")
                    .map_err(|error| plan_datafusion_err!("{error}"))?,
                None,
                SnapshotUpdateKind::CopyOnWrite,
            )
            .with_expected_snapshot_id(Some(Some(7)))
            .with_overwrite_filter(Some(overwrite_filter.clone())),
        );
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let commit = decoded
            .downcast_ref::<IcebergCommitExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not an IcebergCommitExec"))?;
        let filter = commit
            .overwrite_filter()
            .ok_or_else(|| plan_datafusion_err!("decoded commit is missing overwrite_filter"))?;
        assert_eq!(filter, &overwrite_filter);
        Ok(())
    }

    #[test]
    fn test_commit_output_round_trip_and_reconstruction() -> Result<()> {
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
        use sail_delta_lake::physical_plan::DeltaCommitContext;
        use sail_iceberg::physical_plan::commit::commit_exec::CommitOutput;

        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let url = Url::parse("file:///tmp/command-output-codec/")
            .map_err(|e| plan_datafusion_err!("{e}"))?;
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
                    DeltaCommitContext {
                        reads_target_table: matches!(output, CommandOutput::Empty),
                        ..Default::default()
                    },
                    None,
                )
                .with_output(output),
            );
            let rebuilt = delta.replace_children(
                vec![input.clone()],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            let bytes = try_encode_physical_plan(&codec, rebuilt)?;
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
            assert_eq!(decoded.schema(), output.schema());
            let decoded_commit = decoded
                .downcast_ref::<DeltaCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("expected Delta commit"))?;
            assert_eq!(decoded_commit.output(), output);
            assert_eq!(
                decoded_commit.commit_context().reads_target_table,
                matches!(output, CommandOutput::Empty)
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
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        assert!(RemoteExecutionCodec::try_decode_command_output(0).is_err());
        assert!(RemoteExecutionCodec::try_decode_command_output(99).is_err());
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let sink_mode = codec.try_encode_physical_sink_mode(&PhysicalSinkMode::Append)?;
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
            &TaskContext::default(),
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
            let encoded = RemoteExecutionCodec::try_encode_struct_field_matching(mode);
            assert_eq!(
                RemoteExecutionCodec::try_decode_struct_field_matching(encoded)?,
                mode
            );
        }

        assert_eq!(
            RemoteExecutionCodec::try_decode_struct_field_matching(
                r#gen::CastColumnExprNode::default().struct_field_matching,
            )?,
            StructFieldMatching::Name
        );
        assert!(RemoteExecutionCodec::try_decode_struct_field_matching(i32::MAX).is_err());

        for mode in [
            SchemaEvolutionCastMode::Strict,
            SchemaEvolutionCastMode::RelaxedTimezone,
            SchemaEvolutionCastMode::Parquet,
        ] {
            let encoded = RemoteExecutionCodec::try_encode_schema_evolution_cast_mode(mode);
            assert_eq!(
                RemoteExecutionCodec::try_decode_schema_evolution_cast_mode(encoded)?,
                mode
            );
        }
        assert!(RemoteExecutionCodec::try_decode_schema_evolution_cast_mode(i32::MAX).is_err());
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
            crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
                &TaskContext::default(),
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
                &TaskContext::default(),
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
        let plan = Arc::new(FilterExec::try_new(Arc::clone(&dynamic_filter), scan)?)
            as Arc<dyn ExecutionPlan>;

        let codec = RemoteExecutionCodec;
        let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
        let decoded =
            crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
    fn test_round_trip_parquet_source_preserves_metadata_size_hint() -> Result<()> {
        let table_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));
        let mut options = TableParquetOptions::default();
        options.global.metadata_size_hint = Some(12345);
        let source = with_parquet_options(ParquetSource::new(table_schema), options);
        let file_scan = FileScanConfigBuilder::new(
            datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
            Arc::new(source),
        )
        .build();
        let plan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
        let codec = RemoteExecutionCodec;

        let bytes = crate::proto::encode_remote_physical_plan(&codec, plan)?;
        let decoded =
            crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let decoded = decoded
            .downcast_ref::<DataSourceExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a data source"))?;
        let (_, parquet_source) = decoded
            .downcast_to_file_source::<ParquetSource>()
            .ok_or_else(|| plan_datafusion_err!("decoded file source is not Parquet"))?;

        assert_eq!(
            parquet_source
                .table_parquet_options()
                .global
                .metadata_size_hint,
            Some(12345)
        );
        // The source field is private, so compare against the same source with the hint applied.
        assert_eq!(
            format!("{parquet_source:?}"),
            format!(
                "{:?}",
                parquet_source.clone().with_metadata_size_hint(12345)
            )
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
            crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
                    &TaskContext::default(),
                    &converter
                )
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn parquet_exec_roundtrips_partitioned_file_validators() -> Result<()> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::FileGroup;
        use datafusion::execution::object_store::ObjectStoreUrl;

        let file_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let table_schema = TableSchema::from(file_schema);
        let fixed_mtime = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .map_err(|e| plan_datafusion_err!("{e}"))?
            .into();
        let make_file = |path: &str, e_tag: Option<&str>, version: Option<&str>| {
            PartitionedFile::new_from_meta(object_store::ObjectMeta {
                location: object_store::path::Path::from(path),
                last_modified: fixed_mtime,
                size: 128,
                e_tag: e_tag.map(str::to_string),
                version: version.map(str::to_string),
            })
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(table_schema)),
        )
        .with_file_groups(vec![
            FileGroup::from(vec![
                make_file("a.parquet", Some("etag-a"), None),
                make_file("b.parquet", None, Some("ver-b")),
            ]),
            FileGroup::from(vec![
                make_file("c.parquet", Some("etag-c"), Some("ver-c")),
                make_file("d.parquet", None, None),
            ]),
        ])
        .build();
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let codec = RemoteExecutionCodec;
        let bytes = crate::proto::encode_remote_physical_plan(&codec, Arc::clone(&plan))?;
        let decoded =
            crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let scan = decoded
            .downcast_ref::<DataSourceExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet scan"))?;
        let decoded_config = scan
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .ok_or_else(|| plan_datafusion_err!("decoded source is not a file scan"))?;
        assert_eq!(decoded_config.file_groups.len(), 2);
        let g0 = decoded_config.file_groups[0].files();
        assert_eq!(g0[0].object_meta.e_tag.as_deref(), Some("etag-a"));
        assert_eq!(g0[0].object_meta.version, None);
        assert_eq!(g0[1].object_meta.e_tag, None);
        assert_eq!(g0[1].object_meta.version.as_deref(), Some("ver-b"));
        let g1 = decoded_config.file_groups[1].files();
        assert_eq!(g1[0].object_meta.e_tag.as_deref(), Some("etag-c"));
        assert_eq!(g1[0].object_meta.version.as_deref(), Some("ver-c"));
        assert_eq!(g1[1].object_meta.e_tag, None);
        assert_eq!(g1[1].object_meta.version, None);

        // Mismatched file_validators group count must fail decoding.
        let converter = crate::proto::converter::RemotePhysicalProtoConverter::default();
        let mut raw_bytes = Vec::new();
        let remote = Arc::new(RemoteDataSourceExec::new(
            plan.downcast_ref::<DataSourceExec>()
                .ok_or_else(|| plan_datafusion_err!("original plan is not a Parquet scan"))?,
        ));
        codec.try_encode(remote, &mut raw_bytes, &converter)?;
        let node = try_decode_message::<ExtendedPhysicalPlanNode>(&raw_bytes)?;
        let Some(NodeKind::Parquet(orig_parquet)) = node.node_kind.as_ref() else {
            return plan_err!("Expected Parquet codec node");
        };
        // Unmarked scans must default to `immutable_files = false` even under Strict cast mode.
        assert!(!orig_parquet.immutable_files);

        let mut bad_groups = node.clone();
        if let Some(NodeKind::Parquet(parquet)) = bad_groups.node_kind.as_mut() {
            parquet.file_validators.pop();
        }
        assert!(
            codec
                .try_decode(
                    &bad_groups.encode_to_vec(),
                    &[],
                    &TaskContext::default(),
                    &converter
                )
                .is_err()
        );

        // Mismatched per-group file count must also fail decoding.
        let mut bad_files = node;
        if let Some(NodeKind::Parquet(parquet)) = bad_files.node_kind.as_mut() {
            parquet.file_validators[0].files.pop();
        }
        assert!(
            codec
                .try_decode(
                    &bad_files.encode_to_vec(),
                    &[],
                    &TaskContext::default(),
                    &converter
                )
                .is_err()
        );

        // Explicitly marked protocol-immutable files must round-trip `immutable_files = true`.
        let mut imm_file = make_file("immutable.parquet", None, None);
        imm_file
            .extensions
            .insert(sail_common_datafusion::scan::ImmutableParquetFile);
        let imm_config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(TableSchema::from(Arc::new(
                Schema::new(vec![Field::new("id", DataType::Int64, false)]),
            )))),
        )
        .with_file_groups(vec![FileGroup::from(vec![imm_file])])
        .build();
        let imm_scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(imm_config);
        let imm_bytes = crate::proto::encode_remote_physical_plan(&codec, Arc::clone(&imm_scan))?;
        let imm_decoded =
            crate::proto::decode_remote_physical_plan(&TaskContext::default(), &codec, &imm_bytes)?;
        let imm_decoded_config = imm_decoded
            .downcast_ref::<DataSourceExec>()
            .and_then(|s| s.data_source().downcast_ref::<FileScanConfig>())
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet file scan"))?;
        assert!(
            imm_decoded_config.file_groups[0].files()[0]
                .extensions
                .get::<sail_common_datafusion::scan::ImmutableParquetFile>()
                .is_some()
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
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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

        let decoded = round_trip_expr(&expression, schema.as_ref())?;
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
    fn test_round_trip_hilbert_key_expr() -> Result<()> {
        let column_paths = vec![
            vec!["id".to_string()],
            vec!["nested".to_string(), "x".to_string()],
        ];
        let string_boundaries = vec![
            vec!["customer0001".to_string(), "customer9999".to_string()],
            vec![],
        ];
        let expression = Arc::new(
            sail_delta_lake::clustering::hilbert::HilbertKeyExpr::try_new_with_boundaries(
                column_paths.clone(),
                string_boundaries.clone(),
            )?,
        ) as Arc<dyn PhysicalExpr>;
        let context = UnusedPhysicalExprCodecContext;
        let encode_context = PhysicalExprEncodeCtx::new(&context);
        let mut buf = Vec::new();
        RemoteExecutionCodec.try_encode_expr(&expression, &mut buf, &encode_context)?;
        let schema = Schema::empty();
        let decode_context = PhysicalExprDecodeCtx::new(&schema, &context);
        let decoded = RemoteExecutionCodec.try_decode_expr(&buf, &[], &decode_context)?;
        let decoded_hilbert = decoded
            .downcast_ref::<sail_delta_lake::clustering::hilbert::HilbertKeyExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected HilbertKeyExpr after decode"))?;
        assert_eq!(decoded_hilbert.column_paths(), column_paths.as_slice());
        assert_eq!(
            decoded_hilbert.string_boundaries(),
            string_boundaries.as_slice()
        );
        Ok(())
    }

    #[test]
    fn test_round_trip_zorder_key_expr() -> Result<()> {
        let column_paths = vec![
            vec!["amount".to_string()],
            vec!["a".to_string()],
            vec!["nested".to_string(), "x".to_string()],
        ];
        let string_boundaries = vec![
            vec![],
            vec!["customer0001".to_string(), "customer9999".to_string()],
            vec![],
        ];
        let coord_bounds = vec![
            Some((-10_i128.pow(37), 10_i128.pow(37) + 1)),
            Some((10, 1000)),
            None,
        ];
        let expression = Arc::new(
            sail_delta_lake::clustering::zorder::ZOrderKeyExpr::try_new_with_stats(
                column_paths.clone(),
                string_boundaries.clone(),
                coord_bounds.clone(),
            )?,
        ) as Arc<dyn PhysicalExpr>;
        let context = UnusedPhysicalExprCodecContext;
        let encode_context = PhysicalExprEncodeCtx::new(&context);
        let mut buf = Vec::new();
        RemoteExecutionCodec.try_encode_expr(&expression, &mut buf, &encode_context)?;
        let schema = Schema::empty();
        let decode_context = PhysicalExprDecodeCtx::new(&schema, &context);
        let decoded = RemoteExecutionCodec.try_decode_expr(&buf, &[], &decode_context)?;
        let decoded_zorder = decoded
            .downcast_ref::<sail_delta_lake::clustering::zorder::ZOrderKeyExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected ZOrderKeyExpr after decode"))?;
        assert_eq!(decoded_zorder.column_paths(), column_paths.as_slice());
        assert_eq!(
            decoded_zorder.string_boundaries(),
            string_boundaries.as_slice()
        );
        assert_eq!(decoded_zorder.coord_bounds(), coord_bounds.as_slice());
        Ok(())
    }

    #[test]
    fn test_round_trip_iceberg_zorder_expr() -> Result<()> {
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::sorts::sort::SortExec;

        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let inputs: Vec<Arc<dyn PhysicalExpr>> =
            vec![Arc::new(Column::new("x", 0)), Arc::new(Column::new("s", 1))];
        let expr =
            Arc::new(IcebergZOrderExpr::try_new(inputs.clone(), 4, 12)?) as Arc<dyn PhysicalExpr>;

        let plan: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(
            [PhysicalSortExpr::new_default(Arc::clone(&expr))].into(),
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
        ));
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, plan)?;
        let decoded_plan = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let sort = decoded_plan
            .downcast_ref::<SortExec>()
            .ok_or_else(|| plan_datafusion_err!("expected SortExec after decode"))?;
        let decoded = sort.expr()[0]
            .expr
            .downcast_ref::<IcebergZOrderExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected IcebergZOrderExpr after decode"))?;
        assert_eq!(decoded.var_length(), 4);
        assert_eq!(decoded.max_output_size(), 12);
        assert_eq!(decoded.children().len(), 2);
        assert_eq!(decoded.to_string(), expr.to_string());

        let context = UnusedPhysicalExprCodecContext;
        let decode_context = PhysicalExprDecodeCtx::new(&schema, &context);
        let encode_context = PhysicalExprEncodeCtx::new(&context);
        let mut expr_buf = Vec::new();
        codec.try_encode_expr(&expr, &mut expr_buf, &encode_context)?;
        assert!(
            codec
                .try_decode_expr(&expr_buf, &[], &decode_context)
                .is_err()
        );

        for (var_length, max_output_size) in [(0, 12), (4, 0)] {
            let invalid = r#gen::ExtendedPhysicalExprNode {
                expr_kind: Some(r#gen::extended_physical_expr_node::ExprKind::IcebergZorder(
                    r#gen::IcebergZOrderExprNode {
                        var_length,
                        max_output_size,
                    },
                )),
            };
            let invalid_buf = invalid.encode_to_vec();
            assert!(
                codec
                    .try_decode_expr(&invalid_buf, &inputs, &decode_context)
                    .is_err()
            );
        }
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
    fn test_round_trip_hmac_udf() -> Result<()> {
        let decoded = round_trip_udf(ScalarUDF::from(Hmac::new()))?;
        downcast_udf::<Hmac>(&decoded, "Hmac")?;
        assert_eq!(decoded.name(), "hmac");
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
            ScalarUDF::from(DatePart::integer().with_timezone(Some(Arc::from("+05:30:45")))),
            ScalarUDF::from(DatePartFunc::new()),
            ScalarUDF::from(DateTrunc::new().with_timezone(Some(Arc::from("America/Los_Angeles")))),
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
            let mut task_context = TaskContext::default();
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

    fn round_trip_expr(
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_expr(&codec, expr)?;
        let ctx = TaskContext::default();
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
            Arc::new(HigherOrderUDF::new_from_impl(MapZipWith::new(false))),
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
        let encoded_udf = super::super::encode::try_encode_higher_order_udf(as_hof(&physical)?)?;
        let decoded_udf = super::super::decode::try_decode_higher_order_udf(&encoded_udf)?;
        let decoded_udf_inner = decoded_udf.inner();
        let Some(decoded_map_zip_with) =
            (decoded_udf_inner.as_ref() as &dyn Any).downcast_ref::<MapZipWith>()
        else {
            return plan_err!("decoded UDF is not map_zip_with");
        };
        assert!(!decoded_map_zip_with.ansi_mode());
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
            Arc::new(HigherOrderUDF::new_from_impl(MapZipWith::new(true))),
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

        for (last_value_wins, preserve_duplicates) in [(false, false), (true, false), (false, true)]
        {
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
            higher_order_udf_kind: Some(
                r#gen::higher_order_udf::HigherOrderUdfKind::TransformKeys(
                    r#gen::SparkTransformKeysUdf {
                        last_value_wins: true,
                        preserve_duplicates: true,
                    },
                ),
            ),
        };
        assert!(super::super::decode::try_decode_higher_order_udf(&udf).is_err());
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
        let ctx = TaskContext::default();
        let decoded = try_decode_physical_plan(&ctx, &codec, &bytes)?;

        let decoded_proj = decoded
            .downcast_ref::<ProjectionExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a ProjectionExec"))?;
        let decoded_expr = &decoded_proj.expr()[0].expr;
        as_hof(decoded_expr)?;

        assert_same_result(&physical, decoded_expr, schema_ref, vec![Arc::new(list)])
    }

    #[test]
    fn test_round_trip_parquet_write_plan() -> Result<()> {
        use datafusion::physical_plan::empty::EmptyExec;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let ordering = LexOrdering::from([PhysicalSortExpr::new(
            Arc::new(Column::new("a", 0)),
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        )]);
        let required_ordering = vec![Some(ordering.clone().into())];
        let mut options = TableParquetOptions::default();
        options.global.compression =
            Some(datafusion::common::parquet_config::DFParquetCompression::Snappy);
        options.global.created_by = "sail version test".to_string();
        options.global.max_row_group_size = 1234;
        options.global.skip_arrow_metadata = true;
        options.global.bloom_filter_on_write = true;
        let write_id = uuid::Uuid::from_u128(42);
        let codec = RemoteExecutionCodec;

        for (
            ordering,
            write_sorting_columns,
            required_ordering,
            max_records_per_file,
            max_open_files_per_task,
        ) in [
            (Some(ordering), true, required_ordering, 0, 100),
            (None, false, vec![None], 3000, 1),
        ] {
            let max_open_files_per_task = std::num::NonZeroUsize::new(max_open_files_per_task)
                .ok_or_else(|| plan_datafusion_err!("invalid number of open files"))?;
            let write = ParquetWriteExec::try_new(
                Arc::new(EmptyExec::new(Arc::clone(&schema)).with_partitions(3)),
                datafusion::execution::object_store::ObjectStoreUrl::parse("s3://bucket")?,
                object_store::path::Path::from("warehouse/table"),
                write_id,
                vec!["b".to_string()],
                options.clone(),
                ".snappy.parquet".to_string(),
                ordering,
                write_sorting_columns,
                max_open_files_per_task,
            )?
            .with_max_records_per_file(max_records_per_file);
            let bytes = try_encode_physical_plan(&codec, Arc::new(write))?;
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
            let decoded = decoded
                .downcast_ref::<ParquetWriteExec>()
                .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet write"))?;
            assert_eq!(decoded.object_store_url().as_str(), "s3://bucket/");
            assert_eq!(
                decoded.table_path(),
                &object_store::path::Path::from("warehouse/table")
            );
            assert_eq!(decoded.write_id(), &write_id);
            assert_eq!(decoded.partition_columns(), ["b".to_string()]);
            assert_eq!(decoded.options(), &options);
            assert_eq!(decoded.file_suffix(), ".snappy.parquet");
            assert_eq!(decoded.write_sorting_columns(), write_sorting_columns);
            assert_eq!(decoded.max_open_files_per_task(), max_open_files_per_task);
            assert_eq!(decoded.max_records_per_file(), max_records_per_file);
            assert_eq!(decoded.required_input_ordering(), required_ordering);
            assert_eq!(decoded.input().schema(), schema);
            assert_eq!(
                decoded.properties().output_partitioning().partition_count(),
                3
            );
        }
        Ok(())
    }

    #[test]
    fn test_round_trip_partition_commit_nodes() -> Result<()> {
        use datafusion::physical_plan::empty::EmptyExec;

        let codec = RemoteExecutionCodec;
        let ctx = TaskContext::default();
        let write_id = uuid::Uuid::from_u128(99);
        let store_url = datafusion::execution::object_store::ObjectStoreUrl::parse("s3://bucket")?;
        let table_path = object_store::path::Path::from("warehouse/t");
        let empty = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));

        let catalog_config = CatalogFileCommit {
            catalog_table: vec!["glue".into(), "db".into(), "t".into()],
            table_url: "s3://bucket/warehouse/t/".into(),
            write_format: "parquet".into(),
            write_options: vec![("delimiter".into(), "|".into())],
            table_options: vec![("delimiter".into(), ",".into())],
            is_existing_table: true,
            partition_columns: vec!["p1".into(), "p2".into()],
            static_partition: vec![Some("1".into()), None],
            replace_table_json: Some("{\"mode\":\"CreateOrReplace\"}".into()),
            path_glob_filter: Some("*.csv.gz".into()),
        };

        for mode in [
            FileWriteOverwriteMode::None,
            FileWriteOverwriteMode::Full,
            FileWriteOverwriteMode::Static {
                prefix: object_store::path::Path::from("p1=1/p2=a%2Fb"),
            },
            FileWriteOverwriteMode::Dynamic,
        ] {
            let file_commit = FileWriteCommitExec::new(
                Arc::clone(&empty) as Arc<dyn ExecutionPlan>,
                store_url.clone(),
                table_path.clone(),
                write_id,
            )
            .with_overwrite_mode(mode.clone())
            .with_catalog_commit(Some(catalog_config.clone()));
            let bytes = try_encode_physical_plan(&codec, Arc::new(file_commit))?;
            let decoded = try_decode_physical_plan(&ctx, &codec, &bytes)?;
            let decoded = decoded
                .downcast_ref::<FileWriteCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("expected FileWriteCommitExec"))?;
            assert_eq!(decoded.overwrite_mode(), &mode);
            assert_eq!(decoded.catalog_commit(), Some(&catalog_config));

            let staged_writer = Arc::new(StagedFileWriteExec::new(
                Arc::clone(&empty) as Arc<dyn ExecutionPlan>,
                store_url.clone(),
                object_store::path::Path::from("warehouse/t/._sail_staging_test"),
            ));
            let staged_commit = StagedFileWriteCommitExec::new(
                staged_writer,
                store_url.clone(),
                table_path.clone(),
                write_id,
                mode.clone(),
                Some(catalog_config.clone()),
            );
            let bytes = try_encode_physical_plan(&codec, Arc::new(staged_commit))?;
            let decoded = try_decode_physical_plan(&ctx, &codec, &bytes)?;
            let decoded = decoded
                .downcast_ref::<StagedFileWriteCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("expected StagedFileWriteCommitExec"))?;
            assert_eq!(decoded.overwrite_mode(), &mode);
            assert_eq!(decoded.catalog_commit(), Some(&catalog_config));
            assert_eq!(decoded.table_path(), &table_path);
            let decoded_writer = decoded
                .input()
                .downcast_ref::<StagedFileWriteExec>()
                .ok_or_else(|| plan_datafusion_err!("expected StagedFileWriteExec"))?;
            assert_eq!(
                decoded_writer.staging_path(),
                &object_store::path::Path::from("warehouse/t/._sail_staging_test")
            );
        }
        Ok(())
    }

    #[test]
    fn test_round_trip_parquet_write_plan_keeps_planned_schema() -> Result<()> {
        use std::collections::HashMap;

        use datafusion::common::config::ConfigOptions;
        use datafusion::physical_expr::ScalarFunctionExpr;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

        let metadata = |value: &str| HashMap::from([("key".to_string(), value.to_string())]);
        let nested = Field::new("x", DataType::Int64, false).with_metadata(metadata("nested"));
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("s", DataType::Utf8, true),
                Field::new("c", DataType::Struct(vec![nested].into()), false)
                    .with_metadata(metadata("field")),
            ],
            metadata("schema"),
        ));
        // The field of the result of the function has metadata, which is not
        // part of the function expression when the plan is encoded.
        let variant = ScalarFunctionExpr::try_new(
            Arc::new(ScalarUDF::from(ParseJson::default())),
            vec![Arc::new(Column::new("s", 0))],
            schema.as_ref(),
            Arc::new(ConfigOptions::default()),
        )?;
        let input = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr {
                    expr: Arc::new(variant),
                    alias: "v".to_string(),
                },
                ProjectionExpr {
                    expr: Arc::new(Column::new("c", 1)),
                    alias: "c".to_string(),
                },
            ],
            Arc::new(EmptyExec::new(schema)),
        )?);
        let planned = input.schema();
        assert!(!planned.field(0).metadata().is_empty());
        assert_eq!(planned.field(1).metadata(), &metadata("field"));
        assert_eq!(planned.metadata(), &metadata("schema"));

        let write = ParquetWriteExec::try_new(
            input,
            datafusion::execution::object_store::ObjectStoreUrl::parse("s3://bucket")?,
            object_store::path::Path::from("warehouse/table"),
            uuid::Uuid::from_u128(42),
            vec![],
            TableParquetOptions::default(),
            ".parquet".to_string(),
            None,
            false,
            std::num::NonZeroUsize::MIN,
        )?;
        assert_eq!(write.data_schema(), &planned);
        let codec = RemoteExecutionCodec;
        let bytes = try_encode_physical_plan(&codec, Arc::new(write))?;
        let plan = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
        let decoded = plan
            .downcast_ref::<ParquetWriteExec>()
            .ok_or_else(|| plan_datafusion_err!("decoded plan is not a Parquet write"))?;
        assert_eq!(decoded.data_schema(), &planned);
        // The schema is kept when the plan is rewritten.
        let rewritten = Arc::clone(&plan).replace_children(
            vec![Arc::clone(decoded.input())],
            datafusion::physical_plan::ReplaceChildrenOptions::new(
                datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
            ),
        )?;
        let rewritten = rewritten
            .downcast_ref::<ParquetWriteExec>()
            .ok_or_else(|| plan_datafusion_err!("rewritten plan is not a Parquet write"))?;
        assert_eq!(rewritten.data_schema(), &planned);
        Ok(())
    }

    #[test]
    fn test_round_trip_file_write_commit_plan() -> Result<()> {
        use datafusion::physical_plan::empty::EmptyExec;
        use sail_data_source::listing::commit::count_schema;

        let write_id = uuid::Uuid::from_u128(42);
        for overwrite in [false, true] {
            let commit = FileWriteCommitExec::new(
                Arc::new(EmptyExec::new(count_schema())),
                datafusion::execution::object_store::ObjectStoreUrl::parse("s3://bucket")?,
                object_store::path::Path::from("warehouse/table"),
                write_id,
            )
            .with_overwrite(overwrite)
            .with_success_file(!overwrite);
            let codec = RemoteExecutionCodec;
            let bytes = try_encode_physical_plan(&codec, Arc::new(commit))?;
            let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
            let decoded = decoded
                .downcast_ref::<FileWriteCommitExec>()
                .ok_or_else(|| plan_datafusion_err!("decoded plan is not a file write commit"))?;
            assert_eq!(decoded.object_store_url().as_str(), "s3://bucket/");
            assert_eq!(
                decoded.table_path(),
                &object_store::path::Path::from("warehouse/table")
            );
            assert_eq!(decoded.write_id(), &write_id);
            assert_eq!(decoded.overwrite(), overwrite);
            assert_eq!(decoded.write_success_file(), !overwrite);
            assert_eq!(decoded.input().schema(), count_schema());
            assert_eq!(decoded.schema().field(0).name(), "count");
        }
        Ok(())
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;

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

        let ctx = TaskContext::default();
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
        // Nested physical plan codec round trips can exceed the default test thread stack in debug builds.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(range_split_points_and_channel_round_trip)
            .map_err(|e| plan_datafusion_err!("{e}"))?
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    }

    fn range_split_points_and_channel_round_trip() -> Result<()> {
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
        let decoded = try_decode_physical_plan(&TaskContext::default(), &codec, &bytes)?;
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
            .shuffle_partitioning(&TaskContext::default(), &schema, &codec)
            .map_err(|error| {
                plan_datafusion_err!("failed to decode range partitioning: {error}")
            })?;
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
        let lazy = ConvertTzLazy::new(ConvertTz::new());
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
        assert!(!convert_tz.inner().output_ltz());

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

    #[test]
    fn test_round_trip_distributed_coalesce_lazy_with_metadata() -> Result<()> {
        use std::collections::{BTreeMap, HashMap};

        use datafusion::arrow::array::{ArrayRef, FixedSizeBinaryArray};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::common::DFSchema;
        use datafusion::logical_expr::ExprSchemable;
        use datafusion::logical_expr::execution_props::ExecutionProps;
        use datafusion::physical_expr::create_physical_expr;
        use sail_common_datafusion::uuid::{UUID_EXTENSION_NAME, UUID_METADATA_KEY};
        use sail_function::scalar::conditional::coalesce_lazy::CoalesceLazy;

        let uuid_meta = BTreeMap::from([(
            UUID_METADATA_KEY.to_string(),
            UUID_EXTENSION_NAME.to_string(),
        )]);
        let field_meta = HashMap::from([(
            UUID_METADATA_KEY.to_string(),
            UUID_EXTENSION_NAME.to_string(),
        )]);
        let fields = vec![
            Field::new("a", DataType::FixedSizeBinary(16), true).with_metadata(field_meta.clone()),
            Field::new("b", DataType::FixedSizeBinary(16), true).with_metadata(field_meta.clone()),
        ];
        let schema = Arc::new(Schema::new(fields.clone()));
        let dfschema = DFSchema::from_unqualified_fields(fields.into(), HashMap::new())?;
        let logical = CoalesceLazy::call_with_metadata(
            vec![
                datafusion::logical_expr::col("a"),
                datafusion::logical_expr::col("b"),
            ],
            uuid_meta.clone(),
        )?;
        let (_, logical_field) = logical.to_field(&dfschema)?;
        assert_eq!(logical_field.metadata(), &field_meta);

        let physical = create_physical_expr(
            &logical,
            &dfschema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?;
        let physical_field = physical.return_field(schema.as_ref())?;
        assert_eq!(physical_field.metadata(), &field_meta);

        let decoded = round_trip_expr(&physical, schema.as_ref())?;
        let hof = as_hof(&decoded)?;
        let udf_any = hof.fun().inner().as_ref() as &dyn std::any::Any;
        let decoded_udf = udf_any
            .downcast_ref::<CoalesceLazy>()
            .ok_or_else(|| plan_datafusion_err!("decoded HOF should be CoalesceLazy"))?;
        assert_eq!(decoded_udf.return_metadata(), Some(&uuid_meta));
        assert_eq!(decoded_udf, &CoalesceLazy::with_metadata(uuid_meta));
        assert_eq!(decoded.return_field(schema.as_ref())?, physical_field);

        let a_array: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some([1_u8; 16].as_slice()), None, None].into_iter(),
            16,
        )?);
        let b_array: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [
                Some([2_u8; 16].as_slice()),
                Some([3_u8; 16].as_slice()),
                None,
            ]
            .into_iter(),
            16,
        )?);
        assert_same_result(&physical, &decoded, schema, vec![a_array, b_array])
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
    fn test_round_trip_spark_cast_preserves_options() -> Result<()> {
        let timezone = Some(Arc::from("Asia/Shanghai"));
        let target_field = Arc::new(Field::new("out", DataType::Utf8View, true));
        let udf = SparkCast::new(target_field, timezone.clone(), true, false, false, true);
        let decoded = round_trip_udf(ScalarUDF::from(udf))?;
        let decoded = downcast_udf::<SparkCast>(&decoded, "SparkCast")?;
        assert_eq!(decoded.timezone(), Some("Asia/Shanghai"));
        assert!(decoded.ansi_mode());
        assert!(!decoded.is_try());
        assert!(decoded.is_strict_cast());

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
        assert!(decoded.ignore_null_fields());

        let decoded = round_trip_udf(ScalarUDF::from(
            ToJson::new(timezone.into()).with_ignore_null_fields(false),
        ))?;
        let decoded = downcast_udf::<ToJson>(&decoded, "ToJson")?;
        assert_eq!(decoded.session_timezone(), timezone);
        assert!(!decoded.ignore_null_fields());

        Ok(())
    }

    #[test]
    fn test_round_trip_qualified_interval_parsing() -> Result<()> {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::datatypes::{FieldRef, IntervalUnit, TimeUnit};
        use datafusion::common::DFSchema;
        use datafusion::logical_expr::col;
        use datafusion::physical_expr::create_physical_expr;
        use datafusion::physical_expr::execution_props::ExecutionProps;
        use sail_common::spec::{
            DayTimeIntervalField, SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata,
            YearMonthIntervalField,
        };

        let src_field = Field::new("value", DataType::Utf8, true);
        let schema = Arc::new(Schema::new(vec![src_field.clone()]));
        let dfschema = DFSchema::try_from(schema.as_ref().clone())?;
        let with_meta = |dt: DataType, meta: Option<SparkIntervalMetadata>| -> Result<FieldRef> {
            let mut f = Field::new("out", dt, true);
            if let Some(m) = meta {
                f = f.with_metadata(
                    [(
                        SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                        m.to_json().map_err(|e| plan_datafusion_err!("{e}"))?,
                    )]
                    .into_iter()
                    .collect::<std::collections::HashMap<_, _>>(),
                );
            }
            Ok(Arc::new(f))
        };
        for is_try in [false, true] {
            for (target_field, valid) in [
                (
                    with_meta(
                        DataType::Duration(TimeUnit::Microsecond),
                        Some(SparkIntervalMetadata::DayTime {
                            start_field: DayTimeIntervalField::Hour,
                            end_field: DayTimeIntervalField::Hour,
                        }),
                    )?,
                    "1",
                ),
                (
                    with_meta(
                        DataType::Interval(IntervalUnit::YearMonth),
                        Some(SparkIntervalMetadata::YearMonth {
                            start_field: YearMonthIntervalField::Year,
                            end_field: YearMonthIntervalField::Year,
                        }),
                    )?,
                    "1",
                ),
                (
                    with_meta(DataType::Duration(TimeUnit::Microsecond), None)?,
                    "INTERVAL '1' HOUR",
                ),
                (
                    with_meta(DataType::Interval(IntervalUnit::YearMonth), None)?,
                    "INTERVAL '1' YEAR",
                ),
                (
                    with_meta(DataType::Interval(IntervalUnit::MonthDayNano), None)?,
                    "1 month 2 days",
                ),
            ] {
                let udf = ScalarUDF::from(SparkCast::for_cast(
                    &src_field,
                    target_field,
                    None,
                    Some(Arc::from("UTC")),
                    true,
                    is_try,
                ));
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
                let values = if is_try {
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
        let decoded = round_trip_udf(ScalarUDF::from(Date::from_parts(
            true,
            Some(Arc::from("America/Los_Angeles")),
            false,
        )))?;

        let decoded = downcast_udf::<Date>(&decoded, "SparkDate")?;
        assert!(decoded.is_try());
        assert_eq!(decoded.timezone(), Some("America/Los_Angeles"));
        assert!(!decoded.ansi_mode());

        Ok(())
    }

    #[test]
    fn test_round_trip_convert_tz_preserves_output_ltz() -> Result<()> {
        for output_ltz in [false, true] {
            let udf = ConvertTz::with_output_ltz(output_ltz);
            let decoded = round_trip_udf(ScalarUDF::from(udf))?;
            let decoded = downcast_udf::<ConvertTz>(&decoded, "ConvertTz")?;
            assert_eq!(decoded.output_ltz(), output_ltz);
        }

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
        let udf = downcast_udf::<DateFormat>(&decoded, "SparkDateFormat")?;
        assert_eq!(udf.session_timezone(), "UTC");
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

    #[test]
    fn test_round_trip_csv_exec_node_preserves_eq_filters() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
        let codec = RemoteExecutionCodec;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let eq_filters = vec![(0, b"D".to_vec()), (1, b"DUNIT".to_vec())];
        let csv_source =
            CsvSource::new(TableSchema::from(schema)).with_eq_filters(eq_filters.clone());
        let file_scan = FileScanConfigBuilder::new(
            datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(),
            Arc::new(csv_source),
        )
        .build();
        let plan = DataSourceExec::from_data_source(file_scan);
        let remote = Arc::new(RemoteDataSourceExec::new(plan.as_ref()));
        let converter = datafusion_proto::physical_plan::DefaultPhysicalProtoConverter {};

        let mut buf = Vec::new();
        codec.try_encode(remote, &mut buf, &converter)?;
        let decoded = codec.try_decode(&buf, &[], &ctx.task_ctx(), &converter)?;
        let data_source = decoded
            .downcast_ref::<DataSourceExec>()
            .ok_or_else(|| plan_datafusion_err!("expected DataSourceExec"))?;
        let scan_config = data_source
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .ok_or_else(|| plan_datafusion_err!("expected FileScanConfig"))?;
        let decoded_csv = scan_config
            .file_source()
            .downcast_ref::<CsvSource>()
            .ok_or_else(|| plan_datafusion_err!("expected CsvSource"))?;
        assert_eq!(decoded_csv.eq_filters(), eq_filters.as_slice());
        Ok(())
    }
}
