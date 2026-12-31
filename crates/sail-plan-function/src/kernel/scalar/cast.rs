// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Literal, TryCastExpr};
use datafusion_common::ScalarValue;

use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::scalar::bound::{BoundExpr, BoundExprValue};
use crate::kernel::scalar::env::{KernelEnv, record_private_arg_use, record_semantic_arg_target};

pub(crate) fn cast(expr: BoundExpr, data_type: DataType) -> BoundExpr {
    build_cast(expr, data_type, false, false)
}

/// Private kernel-internal representation conversion (for example `Date32` to `Int32` inside date
/// arithmetic) that must not be hoisted into the semantic analyzer graph.
pub(crate) fn private_cast(expr: BoundExpr, data_type: DataType) -> BoundExpr {
    build_cast(expr, data_type, false, true)
}

pub(crate) fn try_cast(expr: BoundExpr, data_type: DataType) -> BoundExpr {
    build_cast(expr, data_type, true, true)
}

pub(crate) fn coerce_bound_value_expr(
    env: &Option<KernelEnv>,
    val: &BoundExprValue,
    target_dt: &DataType,
    _context_label: &str,
) -> PlanFunctionResult<Arc<dyn PhysicalExpr>> {
    let from = val.field.data_type();
    if from == target_dt {
        record_private_arg_use(env, val.argument_index);
        return Ok(Arc::clone(&val.expression));
    }
    if let Some(idx) = val.argument_index {
        record_semantic_arg_target(env, Some(idx), from, target_dt);
    }
    Ok(cast_physical_if_needed(
        Arc::clone(&val.expression),
        from,
        target_dt,
    ))
}

pub(crate) fn cast_physical_if_needed(
    expr: Arc<dyn PhysicalExpr>,
    from: &DataType,
    to: &DataType,
) -> Arc<dyn PhysicalExpr> {
    if from == to {
        expr
    } else {
        Arc::new(CastExpr::new(expr, to.clone(), None))
    }
}

fn build_cast(expr: BoundExpr, data_type: DataType, safe: bool, private: bool) -> BoundExpr {
    BoundExpr::try_build(|| {
        let val = expr.into_value()?;
        let from = val.field.data_type();
        if from == &data_type && !safe {
            record_private_arg_use(&val.env, val.argument_index);
            return Ok(val);
        }
        if !safe && !private && !can_semantic_cast(from, &data_type) {
            return Err(PlanFunctionError::invalid(format!(
                "cannot cast {from} to {data_type}"
            )));
        }
        if private || safe {
            record_private_arg_use(&val.env, val.argument_index);
        } else if let Some(idx) = val.argument_index {
            record_semantic_arg_target(&val.env, Some(idx), from, &data_type);
        }
        let nullable = safe || val.field.is_nullable();
        let constant = val.constant.as_ref().and_then(|sv| {
            use datafusion::arrow::array::Array;
            if sv.is_null() {
                ScalarValue::try_from(&data_type).ok()
            } else if let (ScalarValue::List(arr), DataType::List(target_item)) = (sv, &data_type)
                && arr.len() == 1
                && !arr.is_null(0)
                && arr.value(0).is_empty()
            {
                let empty_values =
                    datafusion::arrow::array::new_empty_array(target_item.data_type());
                let offsets = datafusion::arrow::buffer::OffsetBuffer::from_lengths([0]);
                datafusion::arrow::array::ListArray::try_new(
                    Arc::clone(target_item),
                    offsets,
                    empty_values,
                    None,
                )
                .ok()
                .map(|list| ScalarValue::List(Arc::new(list)))
            } else {
                sv.cast_to(&data_type).ok()
            }
        });
        let phys: Arc<dyn PhysicalExpr> = if !safe
            && val.expression.downcast_ref::<Literal>().is_some()
            && let Some(ref scalar) = constant
            && scalar.data_type() == data_type
        {
            Arc::new(Literal::new(scalar.clone()))
        } else if safe {
            Arc::new(TryCastExpr::new(val.expression, data_type.clone()))
        } else {
            Arc::new(CastExpr::new(val.expression, data_type.clone(), None))
        };
        let field = Arc::new(Field::new(val.field.name(), data_type, nullable));
        Ok(BoundExprValue {
            expression: phys,
            field,
            constant,
            alias: val.alias,
            argument_index: None,
            lambda_parameters: None,
            env: val.env,
        })
    })
}

fn can_semantic_cast(from: &DataType, to: &DataType) -> bool {
    if from == to
        || matches!(from, DataType::Null)
        || matches!(
            to,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    {
        return true;
    }
    if datafusion_common::arrow::compute::can_cast_types(from, to) {
        return true;
    }
    let is_nested = |dt: &DataType| {
        matches!(
            dt,
            DataType::Struct(_)
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::Map(_, _)
                | DataType::Union(_, _)
        )
    };
    !(is_nested(from) && !is_nested(to))
}
