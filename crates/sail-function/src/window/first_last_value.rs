// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::error::Result;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    LimitEffect, PartitionEvaluator, ReversedUDWF, Signature, TypeSignature, Volatility, WindowUDF,
    WindowUDFImpl,
};
use datafusion::scalar::ScalarValue;
use datafusion_common::exec_err;
use sail_common_datafusion::metadata::field_with_type_metadata;

pub fn spark_first_value_udwf(ignore_nulls: bool) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(FirstLastValue::first(ignore_nulls)))
}

pub fn spark_last_value_udwf(ignore_nulls: bool) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(FirstLastValue::last(ignore_nulls)))
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum FirstLastValueKind {
    First,
    Last,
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

    pub fn kind(&self) -> FirstLastValueKind {
        self.kind
    }

    pub fn ignore_nulls(&self) -> bool {
        self.ignore_nulls
    }

    fn new(kind: FirstLastValueKind, ignore_nulls: bool) -> Self {
        Self {
            kind,
            ignore_nulls,
            signature: Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::Any(1)],
                Volatility::Immutable,
            ),
        }
    }
}

impl WindowUDFImpl for FirstLastValue {
    fn name(&self) -> &str {
        match self.kind {
            FirstLastValueKind::First => "first_value",
            FirstLastValueKind::Last => "last_value",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _partition_evaluator_args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(FirstLastValueEvaluator {
            kind: self.kind,
            ignore_nulls: self.ignore_nulls,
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
}

impl PartitionEvaluator for FirstLastValueEvaluator {
    fn evaluate(&mut self, values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> {
        let Some(array) = values.first() else {
            return exec_err!("first_value/last_value requires an argument");
        };
        if range.start == range.end {
            return ScalarValue::try_from(array.data_type());
        }
        match self.valid_index(array, range) {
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
    fn valid_index(&self, array: &ArrayRef, range: &Range<usize>) -> Option<usize> {
        if self.ignore_nulls {
            let slice = array.slice(range.start, range.end.saturating_sub(range.start));
            if let Some(nulls) = slice.logical_nulls()
                && nulls.null_count() > 0
            {
                return self.valid_index_with_nulls(&nulls, range.start);
            }
        }
        match self.kind {
            FirstLastValueKind::First => Some(range.start),
            FirstLastValueKind::Last => range.end.checked_sub(1),
        }
    }

    fn valid_index_with_nulls(&self, nulls: &NullBuffer, offset: usize) -> Option<usize> {
        match self.kind {
            FirstLastValueKind::First => nulls.valid_indices().next().map(|idx| idx + offset),
            FirstLastValueKind::Last => nulls.valid_indices().last().map(|idx| idx + offset),
        }
    }
}
