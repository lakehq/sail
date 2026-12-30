// SPDX-License-Identifier: Apache-2.0

//! Casts whose results differ between Spark and Arrow.
//!
//! # Optimization
//!
//! DataFusion does not look inside a function. A cast planned as [`SparkCast`] is folded for
//! constants, but it loses what DataFusion does for a plain cast: unwrapping it in comparisons,
//! skipping files by their min/max values and keeping the sort order. So keep the plain cast
//! wherever Arrow gives the result of Spark, and use [`SparkCast`] only for the rest.
//!
//! Casts that wrap cannot have these optimizations: `CAST(b AS INT) = 12` is not `b = 12`,
//! because 4294967308 also becomes 12. Casts that clamp or round could get them back, apart from
//! NaN and overflow.
// TODO: Implement `ScalarUDFImpl::preimage` and `output_ordering` for the casts that clamp or round.

use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;

use super::{float_to_decimal, numeric_to_integer};
use crate::error::invalid_arg_count_exec_err;

/// Casts a value to the target type the way Spark does.
///
/// - Numbers, or arrays of numbers, to an integer type: only without ANSI mode, where overflow
///   wraps or clamps and never fails.
/// - FLOAT and DOUBLE to DECIMAL: overflow fails in ANSI mode and is NULL otherwise.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkCast {
    signature: Signature,
    target_type: DataType,
    ansi_mode: bool,
}

impl SparkCast {
    pub fn new(target_type: DataType, ansi_mode: bool) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            target_type,
            ansi_mode,
        }
    }

    pub fn target_type(&self) -> &DataType {
        &self.target_type
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    /// True if a cast to an integer type is supported and source type can hold out-of-range values.
    /// Other supported types: ordinary cast gives same result.
    pub fn is_integer_overflow_possible(from: &DataType, to: &DataType) -> bool {
        numeric_to_integer::is_overflow_possible(from, to)
    }

    fn cast(&self, args: &[ArrayRef]) -> Result<ArrayRef> {
        let [array] = args else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
        };
        match &self.target_type {
            DataType::Decimal128(precision, scale) => {
                float_to_decimal::cast_array(array, *precision, *scale, self.ansi_mode)
            }
            _ if self.ansi_mode => {
                internal_err!("unsupported ANSI cast to {}", self.target_type)
            }
            target_type => numeric_to_integer::cast_array(array, target_type),
        }
    }
}

impl ScalarUDFImpl for SparkCast {
    fn name(&self) -> &str {
        "spark_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        // Spark `Cast.forceNullable`: a cast of FLOAT, DOUBLE or DECIMAL is nullable for all
        // the target types here.
        let nullable = args.arg_fields.iter().any(|field| {
            field.is_nullable() || field.data_type().is_floating() || field.data_type().is_decimal()
        });
        Ok(Arc::new(Field::new(
            self.name(),
            self.target_type.clone(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(|args| self.cast(args), vec![])(&args.args)
    }
}
