// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use datafusion::arrow::datatypes::{ArrowPrimitiveType, FieldRef, Float16Type, Schema};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::{Result, ScalarValue, plan_datafusion_err, plan_err};
use datafusion::datasource::file_format::csv::CsvSink;
use datafusion::datasource::file_format::json::JsonSink;
use datafusion::datasource::physical_plan::FileSink;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::physical_planning_context::ScalarSubqueryResults;
use datafusion::logical_expr::{
    AggregateUDF, HigherOrderUDF, LambdaParametersProgress, ValueOrLambda, WindowUDF,
};
use datafusion::physical_expr::expressions::{LambdaExpr, LambdaVariable, Literal};
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::sorts::partitioned_topk::PartitionedTopKExec;
use datafusion_proto::physical_plan::to_proto::serialize_physical_expr_with_converter;
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalPlanNodeExt,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{
    PhysicalExprNode, PhysicalExtensionExprNode, PhysicalExtensionNode, PhysicalPlanNode,
    physical_expr_node, physical_plan_node,
};
use prost::Message;
use sail_data_source::formats::arrow::ArrowSink;
use sail_data_source::formats::avro::AvroSink;
use sail_data_source::formats::csv::SparkCsvSink;
use sail_data_source::formats::json::SparkJsonSink;

use crate::plan::r#gen::extended_physical_expr_node::ExprKind;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::plan::r#gen::{
    EmptyGroupingSetsExecNode, ExtendedPhysicalExprNode, ExtendedPhysicalPlanNode,
    Float16LiteralExprNode, HigherOrderUdfExprNode, LambdaExprNode, LambdaVariableExprNode,
    ScalarUdfMetadataExprNode,
};
use crate::proto::decode::{try_decode_field_ref, try_decode_higher_order_udf};
use crate::proto::encode::{try_encode_field_ref, try_encode_higher_order_udf};

// Limit the allocation represented by a single count on the wire.
pub(super) const MAX_EMPTY_GROUPING_SETS: usize = 65_536;

struct DecodeFunctionRegistries {
    aggregate_functions: HashMap<String, Arc<AggregateUDF>>,
    window_functions: HashMap<String, Arc<WindowUDF>>,
}

thread_local! {
    static DECODE_FUNCTION_REGISTRIES: RefCell<Option<DecodeFunctionRegistries>> =
        const { RefCell::new(None) };
}

struct DecodeFunctionRegistriesGuard {
    previous: Option<DecodeFunctionRegistries>,
}

impl Drop for DecodeFunctionRegistriesGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        let _ = DECODE_FUNCTION_REGISTRIES.try_with(|cell| {
            if let Ok(mut slot) = cell.try_borrow_mut() {
                *slot = previous;
            }
        });
    }
}

fn enter_decode_function_registries(ctx: &TaskContext) -> Option<DecodeFunctionRegistriesGuard> {
    let registries = DecodeFunctionRegistries {
        aggregate_functions: ctx.aggregate_functions().clone(),
        window_functions: ctx.window_functions().clone(),
    };
    DECODE_FUNCTION_REGISTRIES
        .try_with(|cell| {
            let mut slot = cell.try_borrow_mut().ok()?;
            let previous = slot.replace(registries);
            Some(DecodeFunctionRegistriesGuard { previous })
        })
        .ok()
        .flatten()
}

pub(super) fn lookup_decode_context_udaf(name: &str) -> Option<Arc<AggregateUDF>> {
    DECODE_FUNCTION_REGISTRIES
        .try_with(|cell| {
            cell.try_borrow()
                .ok()?
                .as_ref()
                .and_then(|registries| registries.aggregate_functions.get(name).cloned())
        })
        .ok()
        .flatten()
}

pub(super) fn lookup_decode_context_udwf(name: &str) -> Option<Arc<WindowUDF>> {
    DECODE_FUNCTION_REGISTRIES
        .try_with(|cell| {
            cell.try_borrow()
                .ok()?
                .as_ref()
                .and_then(|registries| registries.window_functions.get(name).cloned())
        })
        .ok()
        .flatten()
}

fn wrap_spark_text_sink(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let Some(exec) = plan.downcast_ref::<DataSinkExec>() else {
        return plan;
    };
    if let Some(csv_sink) = exec.sink().downcast_ref::<CsvSink>() {
        let inner = Arc::new(CsvSink::new(
            csv_sink.config().clone(),
            csv_sink.writer_options().clone(),
        ));
        return Arc::new(DataSinkExec::new(
            Arc::clone(exec.input()),
            Arc::new(SparkCsvSink::new(inner)) as Arc<dyn DataSink>,
            exec.sort_order().clone(),
        ));
    }
    if let Some(json_sink) = exec.sink().downcast_ref::<JsonSink>() {
        let inner = Arc::new(JsonSink::new(
            json_sink.config().clone(),
            json_sink.writer_options().clone(),
        ));
        return Arc::new(DataSinkExec::new(
            Arc::clone(exec.input()),
            Arc::new(SparkJsonSink::new(inner)) as Arc<dyn DataSink>,
            exec.sort_order().clone(),
        ));
    }
    plan
}

#[derive(Default)]
pub(super) struct RemotePhysicalProtoConverter {
    decoded_expressions: RefCell<HashMap<u64, Arc<dyn PhysicalExpr>>>,
}

impl Debug for RemotePhysicalProtoConverter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "RemotePhysicalProtoConverter")
    }
}

impl PhysicalProtoConverterExtension for RemotePhysicalProtoConverter {
    fn proto_to_execution_plan(
        &self,
        proto: &PhysicalPlanNode,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let _registry_guard = matches!(
            proto.physical_plan_type,
            Some(physical_plan_node::PhysicalPlanType::Window(_))
        )
        .then(|| enter_decode_function_registries(ctx.task_ctx()));
        let plan = if let Some(results) = ctx.scalar_subquery_results() {
            let converter = ScopedPhysicalProtoConverter {
                inner: self,
                results,
            };
            converter.default_proto_to_execution_plan(proto, ctx)?
        } else {
            self.default_proto_to_execution_plan(proto, ctx)?
        };
        Ok(wrap_spark_text_sink(plan))
    }

    fn execution_plan_to_proto(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalPlanNode> {
        if let Some(exec) = plan.downcast_ref::<DataSinkExec>() {
            if let Some(spark_csv) = exec.sink().downcast_ref::<SparkCsvSink>() {
                let unwrapped: Arc<dyn ExecutionPlan> = Arc::new(DataSinkExec::new(
                    Arc::clone(exec.input()),
                    Arc::clone(spark_csv.inner()) as Arc<dyn DataSink>,
                    exec.sort_order().clone(),
                ));
                return PhysicalPlanNode::try_from_physical_plan_with_converter(
                    unwrapped, codec, self,
                );
            }
            if let Some(spark_json) = exec.sink().downcast_ref::<SparkJsonSink>() {
                let unwrapped: Arc<dyn ExecutionPlan> = Arc::new(DataSinkExec::new(
                    Arc::clone(exec.input()),
                    Arc::clone(spark_json.inner()) as Arc<dyn DataSink>,
                    exec.sort_order().clone(),
                ));
                return PhysicalPlanNode::try_from_physical_plan_with_converter(
                    unwrapped, codec, self,
                );
            }
        }
        let custom_file_sink = plan
            .downcast_ref::<DataSinkExec>()
            .is_some_and(|exec| exec.sink().is::<ArrowSink>() || exec.sink().is::<AvroSink>());
        if custom_file_sink || plan.is::<PartitionedTopKExec>() {
            // The DataFusion fallback extension encoder bypasses the converter for
            // extension inputs. These nodes consume inputs instead of embedded plans.
            let mut node = vec![];
            codec.try_encode(Arc::clone(plan), &mut node, self)?;
            let inputs = plan
                .children()
                .into_iter()
                .map(|child| self.execution_plan_to_proto(child, codec))
                .collect::<Result<_>>()?;
            return Ok(PhysicalPlanNode {
                physical_plan_type: Some(physical_plan_node::PhysicalPlanType::Extension(
                    PhysicalExtensionNode {
                        node,
                        inputs,
                        plan_name: None,
                    },
                )),
            });
        }
        let proto =
            PhysicalPlanNode::try_from_physical_plan_with_converter(Arc::clone(plan), codec, self)?;
        if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
            let groups = aggregate.group_expr();
            if groups.is_empty() && groups.has_grouping_set() {
                if groups.groups().len() > MAX_EMPTY_GROUPING_SETS {
                    return plan_err!("too many empty grouping sets: {}", groups.groups().len());
                }
                let node = ExtendedPhysicalPlanNode {
                    node_kind: Some(NodeKind::EmptyGroupingSets(EmptyGroupingSetsExecNode {
                        group_count: groups.groups().len() as u64,
                    })),
                };
                return Ok(PhysicalPlanNode {
                    physical_plan_type: Some(physical_plan_node::PhysicalPlanType::Extension(
                        PhysicalExtensionNode {
                            node: node.encode_to_vec(),
                            inputs: vec![proto],
                            plan_name: None,
                        },
                    )),
                });
            }
        }
        Ok(proto)
    }

    fn proto_to_physical_expr(
        &self,
        proto: &PhysicalExprNode,
        input_schema: &Schema,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let decoded = match decode_remote_expr_kind(proto)? {
            Some((ExprKind::Float16Literal(node), inputs)) => {
                if !inputs.is_empty() {
                    return plan_err!("Float16Literal expects no inputs, got {}", inputs.len());
                }
                let value = node
                    .bits
                    .map(|bits| -> Result<_> {
                        let bits = u16::try_from(bits).map_err(|_| {
                            plan_datafusion_err!("Float16Literal bits {bits} do not fit in u16")
                        })?;
                        Ok(<Float16Type as ArrowPrimitiveType>::Native::from_bits(bits))
                    })
                    .transpose()?;
                Ok(Arc::new(Literal::new_with_metadata(
                    ScalarValue::Float16(value),
                    Some(FieldMetadata::from(node.metadata)),
                )) as Arc<dyn PhysicalExpr>)
            }
            Some((ExprKind::HigherOrderUdf(node), inputs)) => {
                self.higher_order_proto_to_expr(node, inputs, input_schema, ctx)
            }
            Some((ExprKind::LambdaVariable(node), _)) => {
                let field = try_decode_field_ref(&node.field)?;
                let index = usize::try_from(node.index).map_err(|_| {
                    plan_datafusion_err!(
                        "LambdaVariable index {} does not fit in usize",
                        node.index
                    )
                })?;
                Ok(Arc::new(LambdaVariable::new(index, field)) as Arc<dyn PhysicalExpr>)
            }
            Some((ExprKind::Lambda(node), inputs)) => {
                let [body] = inputs else {
                    return plan_err!("LambdaExpr expects exactly one input, got {}", inputs.len());
                };
                let body = self.proto_to_physical_expr(body, input_schema, ctx)?;
                Ok(Arc::new(LambdaExpr::try_new(node.params, body)?) as Arc<dyn PhysicalExpr>)
            }
            Some((ExprKind::ScalarUdfMetadata(node), inputs)) => {
                let [inner] = inputs else {
                    return plan_err!(
                        "ScalarUdfMetadata expects exactly one input, got {}",
                        inputs.len()
                    );
                };
                let inner = self.proto_to_physical_expr(inner, input_schema, ctx)?;
                let scalar_udf = inner.downcast_ref::<ScalarFunctionExpr>().ok_or_else(|| {
                    plan_datafusion_err!(
                        "ScalarUdfMetadata expects inner ScalarFunctionExpr, got {inner}"
                    )
                })?;
                let return_field = Arc::new(
                    scalar_udf
                        .return_field(input_schema)?
                        .as_ref()
                        .clone()
                        .with_metadata(node.metadata),
                );
                Ok(Arc::new(ScalarFunctionExpr::new(
                    scalar_udf.name(),
                    Arc::new(scalar_udf.fun().clone()),
                    scalar_udf.args().to_vec(),
                    return_field,
                    Arc::clone(ctx.task_ctx().session_config().options()),
                )) as Arc<dyn PhysicalExpr>)
            }
            _ => self.default_proto_to_physical_expr(proto, input_schema, ctx),
        }?;

        let Some(expression_id) = proto.expr_id else {
            return Ok(decoded);
        };

        let cached = self
            .decoded_expressions
            .borrow()
            .get(&expression_id)
            .cloned();
        if let Some(cached) = cached {
            let children = decoded.children().into_iter().cloned().collect();
            return cached.with_new_children(children);
        }

        self.decoded_expressions
            .borrow_mut()
            .insert(expression_id, Arc::clone(&decoded));
        Ok(decoded)
    }

    fn physical_expr_to_proto(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalExprNode> {
        if let Some(literal) = expr.downcast_ref::<Literal>()
            && let ScalarValue::Float16(value) = literal.value()
        {
            // DataFusion's scalar protobuf widens non-null Float16 values to Float32.
            return extension_expr_to_proto(
                expr,
                ExprKind::Float16Literal(Float16LiteralExprNode {
                    bits: value.map(|value| u32::from(value.to_bits())),
                    metadata: literal.return_field(&Schema::empty())?.metadata().into(),
                }),
                vec![],
            );
        }
        if let Some(hof) = expr.downcast_ref::<HigherOrderFunctionExpr>() {
            return self.higher_order_expr_to_proto(expr, hof, codec);
        }
        if let Some(lambda) = expr.downcast_ref::<LambdaExpr>() {
            return self.lambda_expr_to_proto(expr, lambda, codec);
        }
        if let Some(var) = expr.downcast_ref::<LambdaVariable>() {
            let index = u32::try_from(var.index()).map_err(|_| {
                plan_datafusion_err!("LambdaVariable index {} does not fit in u32", var.index())
            })?;
            return extension_expr_to_proto(
                expr,
                ExprKind::LambdaVariable(LambdaVariableExprNode {
                    index,
                    field: try_encode_field_ref(var.field())?,
                }),
                vec![],
            );
        }
        if let Some(scalar_udf) = expr.downcast_ref::<ScalarFunctionExpr>() {
            let return_field = scalar_udf.return_field(&Schema::empty())?;
            if !return_field.metadata().is_empty() {
                let mut inner = serialize_physical_expr_with_converter(expr, codec, self)?;
                // Only cache the outer metadata-bearing expression under `expr.expression_id()`.
                inner.expr_id = None;
                return extension_expr_to_proto(
                    expr,
                    ExprKind::ScalarUdfMetadata(ScalarUdfMetadataExprNode {
                        metadata: return_field.metadata().into(),
                    }),
                    vec![inner],
                );
            }
        }
        serialize_physical_expr_with_converter(expr, codec, self)
    }
}

/// Extension codecs receive a TaskContext rather than a PhysicalPlanDecodeContext.
/// Carry the enclosing scalar scope through their converter so that decoding
/// embedded plans and expressions does not lose the shared results container.
struct ScopedPhysicalProtoConverter<'a> {
    inner: &'a RemotePhysicalProtoConverter,
    results: &'a ScalarSubqueryResults,
}

impl PhysicalProtoConverterExtension for ScopedPhysicalProtoConverter<'_> {
    fn proto_to_execution_plan(
        &self,
        proto: &PhysicalPlanNode,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let ctx = self.restore_scalar_scope(ctx);
        self.inner.proto_to_execution_plan(proto, &ctx)
    }

    fn proto_to_physical_expr(
        &self,
        proto: &PhysicalExprNode,
        input_schema: &Schema,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let ctx = self.restore_scalar_scope(ctx);
        self.inner.proto_to_physical_expr(proto, input_schema, &ctx)
    }

    fn execution_plan_to_proto(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalPlanNode> {
        self.inner.execution_plan_to_proto(plan, codec)
    }

    fn physical_expr_to_proto(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalExprNode> {
        self.inner.physical_expr_to_proto(expr, codec)
    }
}

impl ScopedPhysicalProtoConverter<'_> {
    fn restore_scalar_scope<'a>(
        &self,
        ctx: &PhysicalPlanDecodeContext<'a>,
    ) -> PhysicalPlanDecodeContext<'a> {
        // A nested ScalarSubqueryExec establishes its own scope, which must win
        // over the enclosing scope retained for extension codec callbacks.
        if ctx.scalar_subquery_results().is_some() {
            ctx.clone()
        } else {
            ctx.with_scalar_subquery_results(self.results.clone())
        }
    }
}

impl RemotePhysicalProtoConverter {
    fn higher_order_expr_to_proto(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        hof: &HigherOrderFunctionExpr,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalExprNode> {
        let inputs = expr
            .children()
            .into_iter()
            .map(|child| self.physical_expr_to_proto(child, codec))
            .collect::<Result<_>>()?;
        extension_expr_to_proto(
            expr,
            ExprKind::HigherOrderUdf(HigherOrderUdfExprNode {
                udf: Some(try_encode_higher_order_udf(hof)?),
            }),
            inputs,
        )
    }

    fn lambda_expr_to_proto(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        lambda: &LambdaExpr,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalExprNode> {
        let inputs = expr
            .children()
            .into_iter()
            .map(|child| self.physical_expr_to_proto(child, codec))
            .collect::<Result<_>>()?;
        extension_expr_to_proto(
            expr,
            ExprKind::Lambda(LambdaExprNode {
                params: lambda.params().to_vec(),
            }),
            inputs,
        )
    }

    fn higher_order_proto_to_expr(
        &self,
        node: HigherOrderUdfExprNode,
        inputs: &[PhysicalExprNode],
        input_schema: &Schema,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let udf = node
            .udf
            .ok_or_else(|| plan_datafusion_err!("missing higher-order function UDF"))?;
        let fun = try_decode_higher_order_udf(&udf)?;
        let mut decoded_values = Vec::with_capacity(inputs.len());
        let mut value_or_lambda = Vec::with_capacity(inputs.len());

        for input in inputs {
            if lambda_proto_parts(input)?.is_some() {
                decoded_values.push(None);
                value_or_lambda.push(ValueOrLambda::Lambda(None));
            } else {
                let expr = self.proto_to_physical_expr(input, input_schema, ctx)?;
                value_or_lambda.push(ValueOrLambda::Value(expr.return_field(input_schema)?));
                decoded_values.push(Some(expr));
            }
        }

        let param_sets =
            self.resolve_lambda_parameters(&fun, inputs, input_schema, &mut value_or_lambda, ctx)?;

        let mut lambda_index = 0usize;
        let args = inputs
            .iter()
            .enumerate()
            .map(|(index, input)| {
                if let Some((params, body)) = lambda_proto_parts(input)? {
                    let fields = param_sets.get(lambda_index).ok_or_else(|| {
                        plan_datafusion_err!("missing lambda parameter fields for `{}`", fun.name())
                    })?;
                    lambda_index += 1;

                    let schema = extend_lambda_schema(input_schema, &params, fields);
                    let body = self.proto_to_physical_expr(body, &schema, ctx)?;
                    Ok(Arc::new(LambdaExpr::try_new(params, body)?) as Arc<dyn PhysicalExpr>)
                } else {
                    decoded_values[index].clone().ok_or_else(|| {
                        plan_datafusion_err!("missing decoded higher-order argument")
                    })
                }
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Arc::new(HigherOrderFunctionExpr::try_new_with_schema(
            fun,
            args,
            input_schema,
            Arc::clone(ctx.task_ctx().session_config().options()),
        )?))
    }

    fn resolve_lambda_parameters(
        &self,
        fun: &HigherOrderUDF,
        inputs: &[PhysicalExprNode],
        input_schema: &Schema,
        value_or_lambda: &mut [ValueOrLambda<FieldRef, Option<FieldRef>>],
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> Result<Vec<Vec<FieldRef>>> {
        let mut step = 0;
        loop {
            match fun.lambda_parameters(step, value_or_lambda)? {
                LambdaParametersProgress::Complete(params) => return Ok(params),
                LambdaParametersProgress::Partial(partial_params) => {
                    let lambda_count = value_or_lambda
                        .iter()
                        .filter(|value| matches!(value, ValueOrLambda::Lambda(_)))
                        .count();
                    if partial_params.len() != lambda_count {
                        return plan_err!(
                            "`{}` returned {} lambda parameter sets, expected {lambda_count}",
                            fun.name(),
                            partial_params.len()
                        );
                    }
                    let mut lambda_ordinal = 0;
                    for (input, value) in inputs.iter().zip(value_or_lambda.iter_mut()) {
                        let ValueOrLambda::Lambda(field) = value else {
                            continue;
                        };
                        let fields = partial_params.get(lambda_ordinal).and_then(Option::as_ref);
                        lambda_ordinal += 1;
                        let Some(fields) = fields else {
                            continue;
                        };
                        let Some((params, body)) = lambda_proto_parts(input)? else {
                            return plan_err!(
                                "`{}` returned parameters for a non-lambda input",
                                fun.name()
                            );
                        };
                        let schema = extend_lambda_schema(input_schema, &params, fields);
                        let body = self.proto_to_physical_expr(body, &schema, ctx)?;
                        *field = Some(body.return_field(&schema)?);
                    }
                    step += 1;
                    let limit = fun.signature().lambda_parameters_max_iterations;
                    if step > limit {
                        return plan_err!(
                            "`{}` lambda parameters did not resolve within {limit} iterations",
                            fun.name()
                        );
                    }
                }
            }
        }
    }
}

fn extension_expr_to_proto(
    expr: &Arc<dyn PhysicalExpr>,
    expr_kind: ExprKind,
    inputs: Vec<PhysicalExprNode>,
) -> Result<PhysicalExprNode> {
    let node = ExtendedPhysicalExprNode {
        expr_kind: Some(expr_kind),
    };
    Ok(PhysicalExprNode {
        expr_id: expr.expression_id(),
        expr_type: Some(physical_expr_node::ExprType::Extension(
            PhysicalExtensionExprNode {
                expr: node.encode_to_vec(),
                inputs,
                expr_name: None,
            },
        )),
    })
}

fn decode_remote_expr_kind(
    proto: &PhysicalExprNode,
) -> Result<Option<(ExprKind, &[PhysicalExprNode])>> {
    let Some(physical_expr_node::ExprType::Extension(extension)) = proto.expr_type.as_ref() else {
        return Ok(None);
    };
    let node = ExtendedPhysicalExprNode::decode(extension.expr.as_slice())
        .map_err(|e| plan_datafusion_err!("failed to decode physical expr: {e}"))?;
    let expr_kind = node
        .expr_kind
        .ok_or_else(|| plan_datafusion_err!("missing physical expr node"))?;
    Ok(Some((expr_kind, extension.inputs.as_slice())))
}

fn lambda_proto_parts(
    proto: &PhysicalExprNode,
) -> Result<Option<(Vec<String>, &PhysicalExprNode)>> {
    match decode_remote_expr_kind(proto)? {
        Some((ExprKind::Lambda(node), inputs)) => {
            let [body] = inputs else {
                return plan_err!("LambdaExpr expects exactly one input, got {}", inputs.len());
            };
            Ok(Some((node.params, body)))
        }
        _ => Ok(None),
    }
}

fn extend_lambda_schema(base: &Schema, params: &[String], fields: &[FieldRef]) -> Schema {
    let mut output: Vec<FieldRef> = base.fields().iter().map(Arc::clone).collect();
    for (name, field) in params.iter().zip(fields) {
        output.push(Arc::new(field.as_ref().clone().with_name(name)));
    }
    Schema::new_with_metadata(output, base.metadata().clone())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::execution::TaskContext;
    use datafusion::logical_expr::{
        ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
        HigherOrderUDFImpl, Operator, Volatility,
    };
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;

    use super::*;
    use crate::proto::codec::RemoteExecutionCodec;

    #[derive(Debug, PartialEq, Eq, Hash)]
    enum InferenceBehavior {
        ChangingFields,
        NeverCompletes,
        WrongParameterCount,
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestInference {
        signature: HigherOrderSignature,
        behavior: InferenceBehavior,
    }

    impl HigherOrderUDFImpl for TestInference {
        fn name(&self) -> &str {
            "test_inference"
        }

        fn signature(&self) -> &HigherOrderSignature {
            &self.signature
        }

        fn lambda_parameters(
            &self,
            step: usize,
            fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
        ) -> Result<LambdaParametersProgress> {
            match self.behavior {
                InferenceBehavior::ChangingFields => {
                    let expected = match step {
                        0 => None,
                        1 => Some(DataType::Int32),
                        _ => Some(DataType::Int64),
                    };
                    let [ValueOrLambda::Lambda(actual)] = fields else {
                        return plan_err!("expected one lambda");
                    };
                    if actual.as_ref().map(|field| field.data_type()) != expected.as_ref() {
                        return plan_err!("unexpected lambda field at step {step}");
                    }
                    let data_type = if step == 0 {
                        DataType::Int32
                    } else {
                        DataType::Int64
                    };
                    let params = vec![Arc::new(Field::new("", data_type, true))];
                    if step >= 2 {
                        Ok(LambdaParametersProgress::Complete(vec![params]))
                    } else {
                        Ok(LambdaParametersProgress::Partial(vec![Some(params)]))
                    }
                }
                InferenceBehavior::NeverCompletes => Ok(LambdaParametersProgress::Partial(vec![
                    Some(vec![Arc::new(Field::new("", DataType::Int32, true))]),
                ])),
                InferenceBehavior::WrongParameterCount => {
                    Ok(LambdaParametersProgress::Partial(vec![]))
                }
            }
        }

        fn return_field_from_args(&self, _args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
            plan_err!("not used")
        }

        fn invoke_with_args(&self, _args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
            plan_err!("not used")
        }
    }

    fn resolve_test_parameters(behavior: InferenceBehavior) -> Result<Vec<Vec<FieldRef>>> {
        let converter = RemotePhysicalProtoConverter::default();
        let body = Arc::new(Column::new("parameter", 0)) as Arc<dyn PhysicalExpr>;
        let lambda = Arc::new(LambdaExpr::try_new(vec!["parameter".to_string()], body)?)
            as Arc<dyn PhysicalExpr>;
        let inputs = vec![converter.physical_expr_to_proto(&lambda, &RemoteExecutionCodec)?];
        let mut signature = HigherOrderSignature::variadic_any(Volatility::Immutable);
        signature.lambda_parameters_max_iterations = 2;
        let fun = HigherOrderUDF::new_from_impl(TestInference {
            signature,
            behavior,
        });
        let mut fields = vec![ValueOrLambda::Lambda(None)];
        let task_context = TaskContext::default();
        let ctx = PhysicalPlanDecodeContext::new(&task_context, &RemoteExecutionCodec);
        converter.resolve_lambda_parameters(&fun, &inputs, &Schema::empty(), &mut fields, &ctx)
    }

    #[test]
    fn test_revisits_lambda_when_parameter_fields_change() -> Result<()> {
        let params = resolve_test_parameters(InferenceBehavior::ChangingFields)?;
        assert_eq!(params[0][0].data_type(), &DataType::Int64);
        Ok(())
    }

    fn round_trip(expr: &Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        let converter = RemotePhysicalProtoConverter::default();
        let codec = DefaultPhysicalExtensionCodec {};
        let task_ctx = TaskContext::default();
        let ctx = PhysicalPlanDecodeContext::new(&task_ctx, &codec);
        let proto = converter.physical_expr_to_proto(expr, &codec)?;
        let proto = PhysicalExprNode::decode(proto.encode_to_vec().as_slice())
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        converter.proto_to_physical_expr(&proto, &Schema::empty(), &ctx)
    }

    #[test]
    fn float16_literal_round_trip_preserves_bits_and_metadata() -> Result<()> {
        let metadata = HashMap::from([("source".to_string(), "literal".to_string())]);
        // Finite values, subnormals, signed zeros/infinities, and NaN payloads.
        for bits in [
            Some(0x3c00),
            Some(0xc100),
            Some(0x0001),
            Some(0x8001),
            Some(0x0000),
            Some(0x8000),
            Some(0x7c00),
            Some(0xfc00),
            Some(0x7e01),
            Some(0xfd23),
            None,
        ] {
            let value = bits.map(<Float16Type as ArrowPrimitiveType>::Native::from_bits);
            let expr: Arc<dyn PhysicalExpr> = Arc::new(Literal::new_with_metadata(
                ScalarValue::Float16(value),
                Some(FieldMetadata::from(metadata.clone())),
            ));
            let decoded = round_trip(&expr)?;
            let literal = decoded
                .downcast_ref::<Literal>()
                .ok_or_else(|| plan_datafusion_err!("expected literal"))?;
            let ScalarValue::Float16(value) = literal.value() else {
                return plan_err!("Float16 literal changed type");
            };
            assert_eq!(value.map(|value| value.to_bits()), bits);
            assert_eq!(decoded.data_type(&Schema::empty())?, DataType::Float16);
            assert_eq!(decoded.nullable(&Schema::empty())?, bits.is_none());
            assert_eq!(
                decoded.return_field(&Schema::empty())?,
                expr.return_field(&Schema::empty())?
            );
        }
        Ok(())
    }

    #[test]
    fn float32_literal_keeps_standard_encoding() -> Result<()> {
        for value in [Some(1.25), None] {
            let expr: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Float32(value)));
            let proto = RemotePhysicalProtoConverter::default()
                .physical_expr_to_proto(&expr, &DefaultPhysicalExtensionCodec {})?;
            assert!(matches!(
                proto.expr_type,
                Some(physical_expr_node::ExprType::Literal(_))
            ));
            let decoded = round_trip(&expr)?;
            assert_eq!(
                decoded
                    .downcast_ref::<Literal>()
                    .ok_or_else(|| plan_datafusion_err!("expected literal"))?
                    .value(),
                &ScalarValue::Float32(value)
            );
        }
        Ok(())
    }

    #[test]
    fn float16_literal_rejects_invalid_payloads() -> Result<()> {
        let converter = RemotePhysicalProtoConverter::default();
        let codec = DefaultPhysicalExtensionCodec {};
        let task_ctx = TaskContext::default();
        let ctx = PhysicalPlanDecodeContext::new(&task_ctx, &codec);
        let expr: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Float16(None)));
        for (bits, inputs, message) in [
            (Some(65536), vec![], "do not fit in u16"),
            (Some(u32::MAX), vec![], "do not fit in u16"),
            (None, vec![PhysicalExprNode::default()], "expects no inputs"),
        ] {
            let proto = extension_expr_to_proto(
                &expr,
                ExprKind::Float16Literal(Float16LiteralExprNode {
                    bits,
                    metadata: HashMap::new(),
                }),
                inputs,
            )?;
            let error = converter
                .proto_to_physical_expr(&proto, &Schema::empty(), &ctx)
                .err()
                .ok_or_else(|| plan_datafusion_err!("invalid payload was accepted"))?;
            assert!(error.to_string().contains(message), "{error}");
        }
        Ok(())
    }

    #[test]
    fn test_rejects_unresolved_or_invalid_lambda_parameters() -> Result<()> {
        let error = resolve_test_parameters(InferenceBehavior::NeverCompletes)
            .err()
            .ok_or_else(|| plan_datafusion_err!("non-converging inference was accepted"))?;
        assert!(error.to_string().contains("within 2 iterations"));

        let error = resolve_test_parameters(InferenceBehavior::WrongParameterCount)
            .err()
            .ok_or_else(|| plan_datafusion_err!("wrong parameter count was accepted"))?;
        assert!(error.to_string().contains("expected 1"));
        Ok(())
    }

    #[test]
    fn float16_literal_nested_in_projection_round_trip() -> Result<()> {
        let converter = RemotePhysicalProtoConverter::default();
        let codec = DefaultPhysicalExtensionCodec {};
        let task_ctx = TaskContext::default();
        let ctx = PhysicalPlanDecodeContext::new(&task_ctx, &codec);
        let value = <Float16Type as ArrowPrimitiveType>::Native::from_bits(0x3c00);
        let literal: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Float16(Some(value))));
        let expression: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(Arc::clone(&literal), Operator::Eq, literal));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![(expression, "equal".to_string())],
            Arc::new(EmptyExec::new(Arc::new(Schema::empty()))),
        )?);
        let proto = converter.execution_plan_to_proto(&plan, &codec)?;
        let proto = PhysicalPlanNode::decode(proto.encode_to_vec().as_slice())
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        let decoded = converter.proto_to_execution_plan(&proto, &ctx)?;
        let projection = decoded
            .downcast_ref::<ProjectionExec>()
            .ok_or_else(|| plan_datafusion_err!("expected projection"))?;
        let expression = &projection.expr()[0].expr;
        let binary = expression
            .downcast_ref::<BinaryExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected binary expression"))?;
        for child in [binary.left(), binary.right()] {
            assert_eq!(
                child
                    .downcast_ref::<Literal>()
                    .ok_or_else(|| plan_datafusion_err!("expected literal"))?
                    .value(),
                &ScalarValue::Float16(Some(value))
            );
        }
        assert_eq!(decoded.schema(), plan.schema());
        Ok(())
    }

    #[test]
    fn scalar_udf_round_trip_preserves_top_level_and_nested_metadata() -> Result<()> {
        use datafusion::common::config::ConfigOptions;
        use datafusion::logical_expr::ScalarUDF;
        use sail_function::scalar::conditional::coalesce::CoalesceFunc;
        use sail_function::scalar::geo::st_geomfromwkb::StGeomFromWKB;

        let schema = Schema::new(vec![Field::new("wkb", DataType::Binary, true)]);
        let st_geom: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(ScalarUDF::from(StGeomFromWKB::new())),
            vec![Arc::new(Column::new("wkb", 0))],
            &schema,
            Arc::new(ConfigOptions::default()),
        )?);
        let expected_geom_field = st_geom.return_field(&schema)?;
        assert!(!expected_geom_field.metadata().is_empty());

        let converter = RemotePhysicalProtoConverter::default();
        let task_ctx = TaskContext::default();
        let ctx = PhysicalPlanDecodeContext::new(&task_ctx, &RemoteExecutionCodec);

        // Top-level metadata-bearing ScalarFunctionExpr wraps in ScalarUdfMetadata
        // with `inner.expr_id = None` and preserves its full return_field on decode.
        let proto = converter.physical_expr_to_proto(&st_geom, &RemoteExecutionCodec)?;
        let Some(physical_expr_node::ExprType::Extension(ext)) = proto.expr_type.as_ref() else {
            return plan_err!("expected ScalarUdfMetadata extension wrapper");
        };
        let [inner_proto] = ext.inputs.as_slice() else {
            return plan_err!("expected single inner ScalarFunctionExpr proto");
        };
        assert_eq!(inner_proto.expr_id, None);
        let mut proto = PhysicalExprNode::decode(proto.encode_to_vec().as_slice())
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        // Verify `decoded_expressions` caches the metadata-bearing outer expression.
        proto.expr_id = Some(42);
        let decoded_top = converter.proto_to_physical_expr(&proto, &schema, &ctx)?;
        let decoded_cached = converter.proto_to_physical_expr(&proto, &schema, &ctx)?;
        assert_eq!(decoded_top.return_field(&schema)?, expected_geom_field);
        assert_eq!(decoded_cached.return_field(&schema)?, expected_geom_field);

        // Nested metadata-bearing ScalarFunctionExpr (including duplicate Arc reference
        // exercising `decoded_expressions` cache) preserves metadata at every level.
        let nested: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(ScalarUDF::from(CoalesceFunc::new())),
            vec![Arc::clone(&st_geom), Arc::clone(&st_geom)],
            &schema,
            Arc::new(ConfigOptions::default()),
        )?);
        let expected_nested_field = nested.return_field(&schema)?;
        assert_eq!(
            expected_nested_field.metadata(),
            expected_geom_field.metadata()
        );
        let decode_converter = RemotePhysicalProtoConverter::default();
        let nested_proto =
            decode_converter.physical_expr_to_proto(&nested, &RemoteExecutionCodec)?;
        let nested_proto = PhysicalExprNode::decode(nested_proto.encode_to_vec().as_slice())
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        let decoded_nested =
            decode_converter.proto_to_physical_expr(&nested_proto, &schema, &ctx)?;
        assert_eq!(decoded_nested.return_field(&schema)?, expected_nested_field);
        let outer_udf = decoded_nested
            .downcast_ref::<ScalarFunctionExpr>()
            .ok_or_else(|| plan_datafusion_err!("expected outer ScalarFunctionExpr"))?;
        assert_eq!(outer_udf.args().len(), 2);
        for child in outer_udf.args() {
            assert_eq!(child.return_field(&schema)?, expected_geom_field);
        }
        Ok(())
    }

    #[test]
    fn scalar_udf_without_metadata_keeps_standard_encoding() -> Result<()> {
        use datafusion::common::config::ConfigOptions;
        use datafusion::logical_expr::ScalarUDF;
        use sail_function::scalar::conditional::coalesce::CoalesceFunc;

        let schema = Schema::new(vec![Field::new("n", DataType::Int32, true)]);
        let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("n", 0));
        let expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(ScalarUDF::from(CoalesceFunc::new())),
            vec![Arc::clone(&col), col],
            &schema,
            Arc::new(ConfigOptions::default()),
        )?);
        assert!(expr.return_field(&schema)?.metadata().is_empty());

        let converter = RemotePhysicalProtoConverter::default();
        let proto = converter.physical_expr_to_proto(&expr, &RemoteExecutionCodec)?;
        assert!(matches!(
            proto.expr_type,
            Some(physical_expr_node::ExprType::ScalarUdf(_))
        ));
        let task_ctx = TaskContext::default();
        let ctx = PhysicalPlanDecodeContext::new(&task_ctx, &RemoteExecutionCodec);
        let decoded = converter.proto_to_physical_expr(&proto, &schema, &ctx)?;
        assert_eq!(decoded.return_field(&schema)?, expr.return_field(&schema)?);
        Ok(())
    }

    #[test]
    fn scalar_udf_metadata_rejects_invalid_payloads() -> Result<()> {
        let converter = RemotePhysicalProtoConverter::default();
        let codec = DefaultPhysicalExtensionCodec {};
        let task_ctx = TaskContext::default();
        let ctx = PhysicalPlanDecodeContext::new(&task_ctx, &codec);
        let literal: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let literal_proto = converter.physical_expr_to_proto(&literal, &codec)?;
        for (inputs, message) in [
            (vec![], "expects exactly one input"),
            (vec![literal_proto], "expects inner ScalarFunctionExpr"),
        ] {
            let proto = extension_expr_to_proto(
                &literal,
                ExprKind::ScalarUdfMetadata(ScalarUdfMetadataExprNode {
                    metadata: HashMap::new(),
                }),
                inputs,
            )?;
            let error = converter
                .proto_to_physical_expr(&proto, &Schema::empty(), &ctx)
                .err()
                .ok_or_else(|| plan_datafusion_err!("invalid payload was accepted"))?;
            assert!(error.to_string().contains(message), "{error}");
        }
        Ok(())
    }
}
