// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::Array;
use datafusion_common::ScalarValue;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    CallArgument, DataType, Deferred, Expression, ExpressionFragment, ExpressionId, ExpressionKind,
    FunctionCall, FunctionSyntax, Origin, PlanContext, PlanGraph, TimeUnit, TimestampZone,
    TypedValue, Value,
};

use crate::error::{PlanServiceError, PlanServiceResult};

/// Converts a `ScalarValue` into a standalone portable `ExpressionFragment`.
pub(crate) fn scalar_value_to_fragment(
    value: &ScalarValue,
    plan_context: PlanContext,
) -> PlanServiceResult<ExpressionFragment> {
    let mut graph = PlanGraph::from_empty(plan_context, true, Origin::none());
    let expr_id = scalar_value_to_expression(&mut graph, value)?;
    Ok(graph
        .extract_expression_fragment(&[expr_id], None, Vec::new())
        .map_err(PlanBackendError::from)?)
}

/// Adds a portable `Expression` representing `value` directly into `graph` without depending
/// on Sail spec types.
pub(crate) fn scalar_value_to_expression(
    graph: &mut PlanGraph,
    value: &ScalarValue,
) -> PlanServiceResult<ExpressionId> {
    if value.is_null() {
        return add_literal(graph, DataType::Null, None);
    }
    match value {
        ScalarValue::Boolean(v) => add_literal(graph, DataType::Boolean, v.map(Value::Boolean)),
        ScalarValue::Int8(v) => add_literal(graph, DataType::Int8, v.map(Value::Int8)),
        ScalarValue::Int16(v) => add_literal(graph, DataType::Int16, v.map(Value::Int16)),
        ScalarValue::Int32(v) => add_literal(graph, DataType::Int32, v.map(Value::Int32)),
        ScalarValue::Int64(v) => add_literal(graph, DataType::Int64, v.map(Value::Int64)),
        ScalarValue::UInt8(v) => add_literal(graph, DataType::UInt8, v.map(Value::UInt8)),
        ScalarValue::UInt16(v) => add_literal(graph, DataType::UInt16, v.map(Value::UInt16)),
        ScalarValue::UInt32(v) => add_literal(graph, DataType::UInt32, v.map(Value::UInt32)),
        ScalarValue::UInt64(v) => add_literal(graph, DataType::UInt64, v.map(Value::UInt64)),
        ScalarValue::Float32(v) => add_literal(
            graph,
            DataType::Float32,
            v.map(|f| Value::Float32Bits(f.to_bits())),
        ),
        ScalarValue::Float64(v) => add_literal(
            graph,
            DataType::Float64,
            v.map(|f| Value::Float64Bits(f.to_bits())),
        ),
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            let sym = v
                .as_deref()
                .map(|s| graph.intern_symbol(s).map_err(PlanBackendError::from))
                .transpose()?;
            add_literal(graph, DataType::Utf8, sym.map(Value::Utf8))
        }
        ScalarValue::Binary(v)
        | ScalarValue::LargeBinary(v)
        | ScalarValue::BinaryView(v)
        | ScalarValue::FixedSizeBinary(_, v) => {
            add_literal(graph, DataType::Binary, v.clone().map(Value::Binary))
        }
        ScalarValue::Date32(v) => add_literal(graph, DataType::Date32, v.map(Value::Date32)),
        ScalarValue::Date64(v) => add_literal(graph, DataType::Date64, v.map(Value::Date64)),
        ScalarValue::TimestampMicrosecond(v, tz) => {
            let zone = if tz.is_some() {
                TimestampZone::Local
            } else {
                TimestampZone::None
            };
            add_literal(
                graph,
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone,
                },
                v.map(|value| Value::Timestamp {
                    value,
                    display: None,
                }),
            )
        }
        ScalarValue::Decimal128(v, precision, scale) => add_literal(
            graph,
            DataType::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            v.map(Value::Decimal128),
        ),
        ScalarValue::Struct(struct_arr) => {
            let mut arguments = Vec::with_capacity(struct_arr.num_columns() * 2);
            for (field, col) in struct_arr.fields().iter().zip(struct_arr.columns().iter()) {
                let name_sym = graph
                    .intern_symbol(field.name())
                    .map_err(PlanBackendError::from)?;
                let name_expr = add_literal(graph, DataType::Utf8, Some(Value::Utf8(name_sym)))?;
                arguments.push(CallArgument {
                    name: None,
                    expression: name_expr,
                });
                let elem_scalar = ScalarValue::try_from_array(col.as_ref(), 0)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let elem_expr = scalar_value_to_expression(graph, &elem_scalar)?;
                arguments.push(CallArgument {
                    name: None,
                    expression: elem_expr,
                });
            }
            add_internal_function_call(graph, "named_struct", arguments)
        }
        ScalarValue::List(list_arr) => {
            let values = list_arr.value(0);
            let mut arguments = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                let elem_scalar = ScalarValue::try_from_array(values.as_ref(), i)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let elem_expr = scalar_value_to_expression(graph, &elem_scalar)?;
                arguments.push(CallArgument {
                    name: None,
                    expression: elem_expr,
                });
            }
            add_internal_function_call(graph, "array", arguments)
        }
        _ => Err(PlanServiceError::Unsupported(format!(
            "unsupported typed default literal: {value:?}"
        ))),
    }
}

fn add_literal(
    graph: &mut PlanGraph,
    dt: DataType,
    val: Option<Value>,
) -> PlanServiceResult<ExpressionId> {
    let data_type = graph.add_data_type(dt).map_err(PlanBackendError::from)?;
    let value = val
        .map(|v| graph.add_value(v).map_err(PlanBackendError::from))
        .transpose()?;
    Ok(graph
        .add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue { data_type, value }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?)
}

fn add_internal_function_call(
    graph: &mut PlanGraph,
    name: &str,
    arguments: Vec<CallArgument>,
) -> PlanServiceResult<ExpressionId> {
    let fn_sym = graph.intern_symbol(name).map_err(PlanBackendError::from)?;
    let site = graph.allocate_site_id().map_err(PlanBackendError::from)?;
    Ok(graph
        .add_expression(Expression::new(
            ExpressionKind::FunctionCall(FunctionCall {
                site,
                function: Deferred::Pending(FunctionSyntax {
                    name: vec![fn_sym],
                    inline_id: None,
                    inline_is_aggregate: false,
                    is_distinct: false,
                    is_user_defined: false,
                    is_internal: Some(true),
                    ignore_nulls: None,
                    filter: None,
                    order_by: Vec::new(),
                    capabilities: Deferred::Pending(()),
                    output_field_names: Vec::new(),
                }),
                arguments,
                argument_constants: Vec::new(),
                argument_metadata: Vec::new(),
                is_distinct: false,
                ignore_nulls: None,
                filter: None,
                order_by: Vec::new(),
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?)
}
