// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::common::cast::as_boolean_array;
use datafusion::error::Result;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    ColumnarValue, LimitEffect, PartitionEvaluator, ReversedUDWF, Signature, TypeSignature,
    Volatility, WindowUDF, WindowUDFImpl,
};
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::scalar::ScalarValue;
use datafusion_common::exec_err;
use datafusion_common::tree_node::TreeNode;
use sail_common_datafusion::metadata::field_with_type_metadata;

pub fn spark_first_value_udwf(ignore_nulls: bool) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(FirstLastValue::first(ignore_nulls)))
}

pub fn spark_last_value_udwf(ignore_nulls: bool) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(FirstLastValue::last(ignore_nulls)))
}

pub fn spark_nth_value_udwf(ignore_nulls: bool) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(FirstLastValue::nth(ignore_nulls)))
}

pub fn spark_nth_value_reversed_udwf(ignore_nulls: bool) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(FirstLastValue::nth_reversed(ignore_nulls)))
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum FirstLastValueKind {
    First,
    Last,
    Nth,
    NthReversed,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FirstLastValue {
    kind: FirstLastValueKind,
    ignore_nulls: bool,
    signature: Signature,
}

impl FirstLastValue {
    pub fn first(ignore_nulls: bool) -> Self {
        Self::new(FirstLastValueKind::First, ignore_nulls)
    }

    pub fn last(ignore_nulls: bool) -> Self {
        Self::new(FirstLastValueKind::Last, ignore_nulls)
    }

    pub fn nth(ignore_nulls: bool) -> Self {
        Self::new(FirstLastValueKind::Nth, ignore_nulls)
    }

    pub fn nth_reversed(ignore_nulls: bool) -> Self {
        Self::new(FirstLastValueKind::NthReversed, ignore_nulls)
    }

    pub fn kind(&self) -> FirstLastValueKind {
        self.kind
    }

    pub fn ignore_nulls(&self) -> bool {
        self.ignore_nulls
    }

    fn new(kind: FirstLastValueKind, ignore_nulls: bool) -> Self {
        let signature = match kind {
            FirstLastValueKind::First | FirstLastValueKind::Last => Signature::one_of(
                vec![
                    TypeSignature::Nullary,
                    TypeSignature::Any(1),
                    TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
            FirstLastValueKind::Nth | FirstLastValueKind::NthReversed => {
                Signature::any(2, Volatility::Immutable)
            }
        };
        Self {
            kind,
            ignore_nulls,
            signature,
        }
    }
}

fn extract_nth_offset(scalar: &ScalarValue) -> Result<usize> {
    let raw: i64 = match scalar {
        ScalarValue::Int8(Some(v)) => i64::from(*v),
        ScalarValue::Int16(Some(v)) => i64::from(*v),
        ScalarValue::Int32(Some(v)) => i64::from(*v),
        ScalarValue::Int64(Some(v)) => *v,
        ScalarValue::UInt8(Some(v)) => i64::from(*v),
        ScalarValue::UInt16(Some(v)) => i64::from(*v),
        ScalarValue::UInt32(Some(v)) => i64::from(*v),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v).unwrap_or(i64::MAX),
        ScalarValue::Null
        | ScalarValue::Int8(None)
        | ScalarValue::Int16(None)
        | ScalarValue::Int32(None)
        | ScalarValue::Int64(None)
        | ScalarValue::UInt8(None)
        | ScalarValue::UInt16(None)
        | ScalarValue::UInt32(None)
        | ScalarValue::UInt64(None) => 0,
        other => {
            return exec_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Expected an integer literal for the second argument of nth_value, got {other}"
            );
        }
    };
    if raw <= 0 {
        return exec_err!(
            "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"nth_value\" due to data type mismatch: The `offset` must be in the range (0, 9223372036854775807], however got {raw}."
        );
    }
    usize::try_from(raw).map_err(|_| {
        datafusion_common::exec_datafusion_err!("nth_value offset {raw} overflows usize")
    })
}

fn is_volatile_physical_expr(expr: &Arc<dyn datafusion_physical_expr::PhysicalExpr>) -> bool {
    expr.exists(|node| {
        Ok((node.as_ref() as &dyn std::any::Any)
            .downcast_ref::<ScalarFunctionExpr>()
            .is_some_and(|f| f.fun().signature().volatility == Volatility::Volatile))
    })
    .unwrap_or(false)
}

fn evaluate_nth_offset_expr(
    expr: &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
) -> Result<usize> {
    if let Some(lit) = (expr.as_ref() as &dyn std::any::Any).downcast_ref::<Literal>() {
        return extract_nth_offset(lit.value());
    }
    if !collect_columns(expr).is_empty() || is_volatile_physical_expr(expr) {
        return exec_err!(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Expected a foldable integer literal for the second argument of nth_value"
        );
    }
    let batch = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    match expr.evaluate(&batch)? {
        ColumnarValue::Scalar(s) => extract_nth_offset(&s),
        ColumnarValue::Array(arr) => {
            let s = ScalarValue::try_from_array(&arr, 0)?;
            extract_nth_offset(&s)
        }
    }
}

impl WindowUDFImpl for FirstLastValue {
    fn name(&self) -> &str {
        match self.kind {
            FirstLastValueKind::First => "first_value",
            FirstLastValueKind::Last => "last_value",
            FirstLastValueKind::Nth | FirstLastValueKind::NthReversed => "nth_value",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let nth = match self.kind {
            FirstLastValueKind::First | FirstLastValueKind::Last => 1,
            FirstLastValueKind::Nth | FirstLastValueKind::NthReversed => {
                let Some(offset_expr) = partition_evaluator_args.input_exprs().get(1) else {
                    return exec_err!("nth_value requires two arguments");
                };
                evaluate_nth_offset_expr(offset_expr)?
            }
        };
        let has_filter = matches!(
            self.kind,
            FirstLastValueKind::First | FirstLastValueKind::Last
        ) && partition_evaluator_args.input_exprs().len() == 2;
        Ok(Box::new(FirstLastValueEvaluator {
            kind: self.kind,
            ignore_nulls: self.ignore_nulls,
            nth,
            has_filter,
        }))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let field = match field_args.input_fields().first() {
            Some(input_field) => field_with_type_metadata(field_args.name(), input_field, true),
            None => Field::new(field_args.name(), DataType::Null, true),
        };
        Ok(Arc::new(field))
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        match self.kind {
            FirstLastValueKind::First => {
                ReversedUDWF::Reversed(spark_last_value_udwf(self.ignore_nulls))
            }
            FirstLastValueKind::Last => {
                ReversedUDWF::Reversed(spark_first_value_udwf(self.ignore_nulls))
            }
            FirstLastValueKind::Nth => {
                ReversedUDWF::Reversed(spark_nth_value_reversed_udwf(self.ignore_nulls))
            }
            FirstLastValueKind::NthReversed => {
                ReversedUDWF::Reversed(spark_nth_value_udwf(self.ignore_nulls))
            }
        }
    }

    fn limit_effect(
        &self,
        _args: &[Arc<dyn datafusion_physical_expr::PhysicalExpr>],
    ) -> LimitEffect {
        LimitEffect::None
    }
}

#[derive(Debug)]
struct FirstLastValueEvaluator {
    kind: FirstLastValueKind,
    ignore_nulls: bool,
    nth: usize,
    has_filter: bool,
}

impl PartitionEvaluator for FirstLastValueEvaluator {
    fn evaluate(&mut self, values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> {
        let Some(array) = values.first() else {
            return exec_err!("first_value/last_value/nth_value requires an argument");
        };
        if range.end > array.len() {
            return exec_err!(
                "first_value/last_value/nth_value frame range {}..{} exceeds array length {}",
                range.start,
                range.end,
                array.len()
            );
        }
        if range.start >= range.end {
            return ScalarValue::try_from(array.data_type());
        }
        let filter_mask = if self.has_filter {
            let mask = values.get(1).map(|arr| as_boolean_array(arr)).transpose()?;
            if let Some(m) = mask
                && range.end > m.len()
            {
                return exec_err!(
                    "first_value/last_value/nth_value filter mask length {} is smaller than frame end {}",
                    m.len(),
                    range.end
                );
            }
            mask
        } else {
            None
        };
        match self.valid_index(array, filter_mask, range) {
            Some(index) => ScalarValue::try_from_array(array, index),
            None => ScalarValue::try_from(array.data_type()),
        }
    }

    fn supports_bounded_execution(&self) -> bool {
        true
    }

    fn uses_window_frame(&self) -> bool {
        true
    }
}

impl FirstLastValueEvaluator {
    fn valid_index(
        &self,
        array: &ArrayRef,
        filter_mask: Option<&BooleanArray>,
        range: &Range<usize>,
    ) -> Option<usize> {
        if let Some(filter) = filter_mask {
            let is_eligible = |idx: usize| -> bool {
                filter.is_valid(idx)
                    && filter.value(idx)
                    && (!self.ignore_nulls || array.is_valid(idx))
            };
            return match self.kind {
                FirstLastValueKind::First => (range.start..range.end).find(|&idx| is_eligible(idx)),
                FirstLastValueKind::Last => {
                    (range.start..range.end).rev().find(|&idx| is_eligible(idx))
                }
                FirstLastValueKind::Nth | FirstLastValueKind::NthReversed => None,
            };
        }
        let len = range.end.saturating_sub(range.start);
        if self.ignore_nulls {
            let slice = array.slice(range.start, len);
            if let Some(nulls) = slice.logical_nulls()
                && nulls.null_count() > 0
            {
                return self.valid_index_with_nulls(&nulls, range.start);
            }
        }
        match self.kind {
            FirstLastValueKind::First => Some(range.start),
            FirstLastValueKind::Last => range.end.checked_sub(1),
            FirstLastValueKind::Nth => {
                (self.nth >= 1 && self.nth <= len).then(|| range.start + (self.nth - 1))
            }
            FirstLastValueKind::NthReversed => {
                (self.nth >= 1 && self.nth <= len).then(|| range.end - self.nth)
            }
        }
    }

    fn valid_index_with_nulls(&self, nulls: &NullBuffer, offset: usize) -> Option<usize> {
        match self.kind {
            FirstLastValueKind::First => nulls.valid_indices().next().map(|idx| idx + offset),
            FirstLastValueKind::Last => (0..nulls.len())
                .rev()
                .find(|&i| nulls.is_valid(i))
                .map(|idx| idx + offset),
            FirstLastValueKind::Nth => self
                .nth
                .checked_sub(1)
                .and_then(|k| nulls.valid_indices().nth(k))
                .map(|idx| idx + offset),
            FirstLastValueKind::NthReversed => {
                let valid_count = nulls.len().saturating_sub(nulls.null_count());
                if self.nth == 0 || self.nth > valid_count {
                    return None;
                }
                (0..nulls.len())
                    .rev()
                    .filter(|&i| nulls.is_valid(i))
                    .nth(self.nth - 1)
                    .map(|idx| idx + offset)
            }
        }
    }
}
