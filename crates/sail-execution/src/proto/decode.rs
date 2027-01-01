// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, FieldRef, Schema};
use datafusion::common::{Result, plan_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::HigherOrderUDF;
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::from_proto::parse_protobuf_partitioning;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalPlanNodeExt,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{
    Partitioning as ProtoPartitioning, PhysicalExprNode, PhysicalPlanNode,
};
use prost::Message;
use sail_function::scalar::array::array_aggregate::ArrayAggregate;
use sail_function::scalar::array::array_exists::ArrayExists;
use sail_function::scalar::array::array_filter::ArrayFilter;
use sail_function::scalar::array::array_forall::ArrayForall;
use sail_function::scalar::array::array_sort::ArraySort;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::array::array_zip_with::ArrayZipWith;
use sail_function::scalar::array::sequence::{Sequence, SequenceLazy};
use sail_function::scalar::conditional::coalesce_lazy::CoalesceLazy;
use sail_function::scalar::conditional::nullif::NullIfOnce;
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};
use sail_function::scalar::map::map_filter::MapFilter;
use sail_function::scalar::map::map_zip_with::MapZipWith;
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::string::regexp_instr::RegexpInstr;

use crate::plan::r#gen;
use crate::plan::r#gen::higher_order_udf::HigherOrderUdfKind;
use crate::proto::converter::RemotePhysicalProtoConverter;

#[cfg(test)]
pub fn decode_remote_physical_plan(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
) -> Result<Arc<dyn ExecutionPlan>> {
    // The remote codec decodes data sources directly into `DataSourceExec`.
    // `RemoteDataSourceExec` is only used before encoding to bypass DataFusion's
    // built-in `DataSourceExec` codec.
    try_decode_physical_plan(ctx, codec, buf)
}

pub fn decode_remote_physical_expr(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    try_decode_physical_expr(ctx, codec, buf, schema)
}

pub fn decode_remote_partitioning(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
    schema: &Schema,
) -> Result<Partitioning> {
    let partitioning = try_decode_message::<ProtoPartitioning>(buf)?;
    let converter = RemotePhysicalProtoConverter::default();
    parse_protobuf_partitioning(
        Some(&partitioning),
        &PhysicalPlanDecodeContext::new(ctx, codec),
        schema,
        &converter,
    )?
    .ok_or_else(|| plan_datafusion_err!("no partitioning found"))
}

pub(super) fn try_decode_message<M>(buf: &[u8]) -> Result<M>
where
    M: Message + Default,
{
    let message =
        M::decode(buf).map_err(|e| plan_datafusion_err!("failed to decode message: {e}"))?;
    Ok(message)
}

pub(super) fn try_decode_schema(buf: &[u8]) -> Result<Schema> {
    let schema = try_decode_message::<gen_datafusion_common::Schema>(buf)?;
    Ok((&schema).try_into()?)
}

pub(super) fn try_decode_field_ref(buf: &[u8]) -> Result<FieldRef> {
    let field = try_decode_message::<gen_datafusion_common::Field>(buf)?;
    let field: Field = (&field).try_into()?;
    Ok(Arc::new(field))
}

#[cfg(test)]
pub(super) fn try_decode_physical_plan(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = try_decode_message::<PhysicalPlanNode>(buf)?;
    proto_to_physical_plan(ctx, codec, &plan)
}

pub(super) fn try_decode_physical_plan_with_converter(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    buf: &[u8],
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = try_decode_message::<PhysicalPlanNode>(buf)?;
    proto_to_physical_plan_with_converter(ctx, codec, proto_converter, &plan)
}

pub(crate) fn proto_to_physical_plan(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    plan: &PhysicalPlanNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let converter = RemotePhysicalProtoConverter::default();
    proto_to_physical_plan_with_converter(ctx, codec, &converter, plan)
}

pub(super) fn proto_to_physical_plan_with_converter(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    plan: &PhysicalPlanNode,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.try_into_physical_plan_with_converter(ctx, codec, proto_converter)
}

pub(super) fn try_decode_physical_expr(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    let expr = try_decode_message::<PhysicalExprNode>(buf)?;
    proto_to_physical_expr(ctx, codec, &expr, schema)
}

pub(super) fn try_decode_physical_expr_with_converter(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    buf: &[u8],
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    let expr = try_decode_message::<PhysicalExprNode>(buf)?;
    proto_to_physical_expr_with_converter(ctx, codec, proto_converter, &expr, schema)
}

pub(super) fn proto_to_physical_expr(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    expr: &PhysicalExprNode,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    let converter = RemotePhysicalProtoConverter::default();
    proto_to_physical_expr_with_converter(ctx, codec, &converter, expr, schema)
}

pub(super) fn proto_to_physical_expr_with_converter(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    proto_converter: &dyn PhysicalProtoConverterExtension,
    expr: &PhysicalExprNode,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    proto_converter.proto_to_physical_expr(
        expr,
        schema,
        &PhysicalPlanDecodeContext::new(ctx, codec),
    )
}

pub(super) fn try_decode_higher_order_udf(
    udf: &r#gen::HigherOrderUdf,
) -> Result<Arc<HigherOrderUDF>> {
    let udf_kind = udf
        .higher_order_udf_kind
        .as_ref()
        .cloned()
        .ok_or_else(|| plan_datafusion_err!("missing higher-order function UDF"))?;
    let decode_metadata = |metadata: std::collections::HashMap<String, String>| {
        (!metadata.is_empty()).then(|| metadata.into_iter().collect())
    };
    Ok(match udf_kind {
        HigherOrderUdfKind::MapFilter(r#gen::SparkMapFilterUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(MapFilter::new()))
        }
        HigherOrderUdfKind::TransformValues(r#gen::SparkTransformValuesUdf { return_metadata }) => {
            Arc::new(HigherOrderUDF::new_from_impl(
                TransformValues::new().with_return_metadata(decode_metadata(return_metadata)),
            ))
        }
        HigherOrderUdfKind::TransformKeys(r#gen::SparkTransformKeysUdf {
            last_value_wins,
            preserve_duplicates,
            return_metadata,
        }) => {
            let transform_keys = match (last_value_wins, preserve_duplicates) {
                (true, true) => {
                    return Err(datafusion::common::DataFusionError::Plan(
                        "transform_keys cannot both keep last values and preserve duplicate keys"
                            .to_owned(),
                    ));
                }
                (false, true) => TransformKeys::new_preserving_duplicates(),
                (last_value_wins, false) => TransformKeys::new(last_value_wins),
            }
            .with_return_metadata(decode_metadata(return_metadata));
            Arc::new(HigherOrderUDF::new_from_impl(transform_keys))
        }
        HigherOrderUdfKind::Filter(r#gen::SparkArrayFilterUdf { index_first }) => {
            if index_first {
                Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new_index_first()))
            } else {
                Arc::new(HigherOrderUDF::new_from_impl(ArrayFilter::new()))
            }
        }
        HigherOrderUdfKind::Transform(r#gen::SparkArrayTransformUdf {
            index_first,
            return_metadata,
        }) => {
            let udf = if index_first {
                ArrayTransform::new_index_first()
            } else {
                ArrayTransform::new()
            }
            .with_return_metadata(decode_metadata(return_metadata));
            Arc::new(HigherOrderUDF::new_from_impl(udf))
        }
        HigherOrderUdfKind::Aggregate(r#gen::SparkArrayAggregateUdf {
            element_first,
            return_metadata,
        }) => {
            let udf = if element_first {
                ArrayAggregate::new_element_first()
            } else {
                ArrayAggregate::new()
            }
            .with_return_metadata(decode_metadata(return_metadata));
            Arc::new(HigherOrderUDF::new_from_impl(udf))
        }
        HigherOrderUdfKind::Exists(r#gen::SparkArrayExistsUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(ArrayExists::new()))
        }
        HigherOrderUdfKind::Forall(r#gen::SparkArrayForallUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(ArrayForall::new()))
        }
        HigherOrderUdfKind::RegexpInstr(r#gen::SparkRegexpInstrUdf { ansi_mode }) => {
            Arc::new(HigherOrderUDF::new_from_impl(RegexpInstr::new(ansi_mode)))
        }
        HigherOrderUdfKind::Sort(r#gen::SparkArraySortUdf { swapped }) => {
            if swapped {
                Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new_swapped()))
            } else {
                Arc::new(HigherOrderUDF::new_from_impl(ArraySort::new()))
            }
        }
        HigherOrderUdfKind::SparkSequenceLazy(r#gen::SparkSequenceUdf {
            session_timezone,
            ansi_mode,
        }) => Arc::new(HigherOrderUDF::new_from_impl(SequenceLazy::new(
            Sequence::new(Arc::from(session_timezone), ansi_mode),
        ))),
        HigherOrderUdfKind::CoalesceLazy(r#gen::CoalesceLazyUdf { return_metadata }) => {
            let udf = if return_metadata.is_empty() {
                CoalesceLazy::new()
            } else {
                CoalesceLazy::with_metadata(return_metadata.into_iter().collect())
            };
            Arc::new(HigherOrderUDF::new_from_impl(udf))
        }
        HigherOrderUdfKind::NullifOnce(r#gen::NullIfOnceUdf {}) => {
            Arc::new(HigherOrderUDF::new_from_impl(NullIfOnce::new()))
        }
        HigherOrderUdfKind::ConvertTzLazy(r#gen::ConvertTzUdf {
            classic,
            null_short_circuit,
            ..
        }) => {
            let convert_tz = ConvertTz::new(classic);
            let convert_tz = if null_short_circuit {
                convert_tz.with_null_short_circuit()
            } else {
                convert_tz
            };
            Arc::new(HigherOrderUDF::new_from_impl(ConvertTzLazy::new(
                convert_tz,
            )))
        }
        HigherOrderUdfKind::ZipWith(r#gen::SparkArrayZipWithUdf { return_metadata }) => {
            Arc::new(HigherOrderUDF::new_from_impl(
                ArrayZipWith::new().with_return_metadata(decode_metadata(return_metadata)),
            ))
        }
        HigherOrderUdfKind::MapZipWith(r#gen::SparkMapZipWithUdf {
            ansi_mode,
            session_timezone,
            return_metadata,
        }) => Arc::new(HigherOrderUDF::new_from_impl(
            MapZipWith::new(ansi_mode, Arc::from(session_timezone))
                .with_return_metadata(decode_metadata(return_metadata)),
        )),
    })
}
