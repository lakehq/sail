// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/c18e5d974c49382ba892fa9f89ce71d3aa0ab8ae/datafusion/expr-common/src/type_coercion/binary.rs

//!
//! # Intentional divergences from Spark
//!
//! Sail diverges from Spark only when correctness is preserved: to fix Spark's bugs or incorrect
//! errors, to replace undesirable Spark inconsistencies with more consistent behavior within Sail,
//! or as a deliberate design choice. Each divergence below states which.
//!
//! - Explicit casts: `CAST(expr AS type)` supports some casts that Spark rejects.
//!
//! Coercion rules for matching argument types for binary operators

// The file is copied as a whole, including the functions that Sail does not use.
#![expect(dead_code)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, new_empty_array};
use arrow::compute::can_cast_types;
use arrow::datatypes::IntervalUnit::MonthDayNano;
use arrow::datatypes::TimeUnit::*;
use arrow::datatypes::{
    DECIMAL32_MAX_PRECISION, DECIMAL32_MAX_SCALE, DECIMAL64_MAX_PRECISION, DECIMAL64_MAX_SCALE,
    DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE,
    DataType, Field, FieldRef, Fields, TimeUnit,
};
use datafusion_common::{
    Diagnostic, Result, Span, Spans, exec_err, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion_expr::Operator;
use itertools::Itertools;

/// The type signature of an instantiation of binary operator expression such as
/// `lhs + rhs`
struct Signature {
    /// The type to coerce the left argument to
    lhs: DataType,
    /// The type to coerce the right argument to
    rhs: DataType,
    /// The return type of the expression
    ret: DataType,
}

impl Signature {
    /// A signature where the inputs are the same type as the output
    fn uniform(t: DataType) -> Self {
        Self {
            lhs: t.clone(),
            rhs: t.clone(),
            ret: t,
        }
    }

    /// A signature where the inputs are the same type with a boolean output
    fn comparison(t: DataType) -> Self {
        Self {
            lhs: t.clone(),
            rhs: t,
            ret: DataType::Boolean,
        }
    }
}

/// Provides type information about a binary expression, coercing different
/// input types into a sensible output type.
pub struct BinaryTypeCoercer<'a> {
    lhs: &'a DataType,
    op: &'a Operator,
    rhs: &'a DataType,
    session_time_zone: Option<&'a str>,

    lhs_spans: Spans,
    op_spans: Spans,
    rhs_spans: Spans,
}

impl<'a> BinaryTypeCoercer<'a> {
    /// Creates a new [`BinaryTypeCoercer`], for reasoning about the input
    /// and output types of a binary expression.
    pub fn new(lhs: &'a DataType, op: &'a Operator, rhs: &'a DataType) -> Self {
        Self {
            lhs,
            op,
            rhs,
            session_time_zone: None,
            lhs_spans: Spans::new(),
            op_spans: Spans::new(),
            rhs_spans: Spans::new(),
        }
    }

    /// Sets the session timezone used to coerce mixed timezone-aware and
    /// timezone-naive timestamps for comparisons.
    pub fn with_session_time_zone(mut self, session_time_zone: Option<&'a str>) -> Self {
        self.session_time_zone = session_time_zone;
        self
    }

    /// Sets the spans information for the left side of the binary expression,
    /// so better diagnostics can be provided in case of errors.
    pub fn set_lhs_spans(&mut self, spans: Spans) {
        self.lhs_spans = spans;
    }

    /// Sets the spans information for the operator of the binary expression, so
    /// better diagnostics can be provided in case of errors.
    pub fn set_op_spans(&mut self, spans: Spans) {
        self.op_spans = spans;
    }

    /// Sets the spans information for the right side of the binary expression,
    /// so better diagnostics can be provided in case of errors.
    pub fn set_rhs_spans(&mut self, spans: Spans) {
        self.rhs_spans = spans;
    }

    fn span(&self) -> Option<Span> {
        Span::union_iter(
            [self.lhs_spans.first(), self.rhs_spans.first()]
                .iter()
                .copied()
                .flatten(),
        )
    }

    /// Returns a [`Signature`] for applying `op` to arguments of type `lhs` and `rhs`
    fn signature(&'a self) -> Result<Signature> {
        // Special handling for arithmetic operations with both `lhs` and `rhs` NULL:
        // When both operands are NULL, we are providing a concrete numeric type (Int64)
        // to allow the arithmetic operation to proceed. This ensures NULL `op` NULL returns NULL
        // instead of failing during planning.
        if matches!((self.lhs, self.rhs), (DataType::Null, DataType::Null))
            && self.op.is_numerical_operators()
        {
            return Ok(Signature::uniform(DataType::Int64));
        }

        if let Some(coerced) = null_coercion(self.lhs, self.rhs) {
            // Special handling for arithmetic + null coercion:
            // For arithmetic operators on non-temporal types, we must handle the result type here using Arrow's numeric kernel.
            // This is because Arrow expects concrete numeric types, and this ensures the correct result type (e.g., for NULL + Int32, result is Int32).
            // For all other cases (including temporal arithmetic and non-arithmetic operators),
            // we can delegate to signature_inner(&coerced, &coerced), which handles the necessary logic for those operators.
            // In those cases, signature_inner is designed to work with the coerced type, even if it originated from a NULL.
            if self.op.is_numerical_operators() && !coerced.is_temporal() {
                let ret = self.get_result(&coerced, &coerced).map_err(|e| {
                    plan_datafusion_err!(
                        "Cannot get result type for arithmetic operation {coerced} {} {coerced}: {e}",
                        self.op
                    )
                })?;

                return Ok(Signature {
                    lhs: coerced.clone(),
                    rhs: coerced,
                    ret,
                });
            }
            return self.signature_inner(&coerced, &coerced);
        }
        self.signature_inner(self.lhs, self.rhs)
    }

    /// Returns the result type for arithmetic operations
    fn get_result(&self, lhs: &DataType, rhs: &DataType) -> arrow::error::Result<DataType> {
        use arrow::compute::kernels::numeric::*;
        let l = new_empty_array(lhs);
        let r = new_empty_array(rhs);

        let result = match self.op {
            Operator::Plus => add_wrapping(&l, &r),
            Operator::Minus => sub_wrapping(&l, &r),
            Operator::Multiply => mul_wrapping(&l, &r),
            Operator::Divide => div(&l, &r),
            Operator::Modulo => rem(&l, &r),
            _ => unreachable!(),
        };
        result.map(|x| x.data_type().clone())
    }

    fn signature_inner(&'a self, lhs: &DataType, rhs: &DataType) -> Result<Signature> {
        use Operator::*;
        use arrow::datatypes::DataType::*;
        let result = match self.op {
            Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom => {
                comparison_coercion_with_session_timezone_inner(lhs, rhs, self.session_time_zone)
                    .map(Signature::comparison)
                    .ok_or_else(|| {
                        plan_datafusion_err!(
                            "Cannot infer common argument type for comparison operation {} {} {}",
                            self.lhs,
                            self.op,
                            self.rhs
                        )
                    })
            }
            And | Or => {
                if matches!((lhs, rhs), (Boolean | Null, Boolean | Null)) {
                    // Logical binary boolean operators can only be evaluated for
                    // boolean or null arguments.
                    Ok(Signature::uniform(Boolean))
                } else {
                    plan_err!(
                        "Cannot infer common argument type for logical boolean operation {} {} {}",
                        self.lhs,
                        self.op,
                        self.rhs
                    )
                }
            }
            RegexMatch | RegexIMatch | RegexNotMatch | RegexNotIMatch => regex_coercion(lhs, rhs)
                .map(Signature::comparison)
                .ok_or_else(|| {
                    plan_datafusion_err!(
                        "Cannot infer common argument type for regex operation {} {} {}",
                        self.lhs,
                        self.op,
                        self.rhs
                    )
                }),
            LikeMatch | ILikeMatch | NotLikeMatch | NotILikeMatch => regex_coercion(lhs, rhs)
                .map(Signature::comparison)
                .ok_or_else(|| {
                    plan_datafusion_err!(
                        "Cannot infer common argument type for regex operation {} {} {}",
                        self.lhs,
                        self.op,
                        self.rhs
                    )
                }),
            BitwiseAnd | BitwiseOr | BitwiseXor | BitwiseShiftRight | BitwiseShiftLeft => {
                bitwise_coercion(lhs, rhs)
                    .map(Signature::uniform)
                    .ok_or_else(|| {
                        plan_datafusion_err!(
                            "Cannot infer common type for bitwise operation {} {} {}",
                            self.lhs,
                            self.op,
                            self.rhs
                        )
                    })
            }
            StringConcat => string_concat_coercion(lhs, rhs).ok_or_else(|| {
                plan_datafusion_err!(
                    "Cannot infer common string type for string concat operation {} {} {}",
                    self.lhs,
                    self.op,
                    self.rhs
                )
            }),
            AtArrow | ArrowAt => {
                // Array contains or search (similar to LIKE) operation
                array_coercion(lhs, rhs)
                    .or_else(|| like_coercion(lhs, rhs))
                    .map(Signature::comparison)
                    .ok_or_else(|| {
                        plan_datafusion_err!(
                            "Cannot infer common argument type for operation {} {} {}",
                            self.lhs,
                            self.op,
                            self.rhs
                        )
                    })
            }
            AtAt => {
                // text search has similar signature to LIKE
                like_coercion(lhs, rhs)
                    .map(Signature::comparison)
                    .ok_or_else(|| {
                        plan_datafusion_err!(
                            "Cannot infer common argument type for AtAt operation {} {} {}",
                            self.lhs,
                            self.op,
                            self.rhs
                        )
                    })
            }
            Minus if is_date_minus_date(lhs, rhs) => {
                return Ok(Signature {
                    lhs: lhs.clone(),
                    rhs: rhs.clone(),
                    ret: Int64,
                });
            }
            Plus | Minus if is_time_interval_arithmetic(lhs, rhs, self.op) => {
                // `time ± interval` yields a `time` wrapped within the 24-hour clock,
                // matching PostgreSQL and DuckDB (e.g. `time '23:30' + interval '2 hours'`
                // is `01:30:00`). The interval is normalized to `MonthDayNano`; the time
                // operand keeps its own unit and is also the result type -- mirroring
                // `timestamp/date + interval`, which preserve their unit and apply the
                // interval at that resolution. So, like `timestamp(s) + interval
                // '1 nanosecond'`, `time(s) + interval '1 nanosecond'` is a no-op rather
                // than widening the type.
                let (lhs, rhs, ret) = match (lhs, rhs) {
                    (Interval(_), time) => (Interval(MonthDayNano), time.clone(), time.clone()),
                    (time, _) => (time.clone(), Interval(MonthDayNano), time.clone()),
                };
                return Ok(Signature { lhs, rhs, ret });
            }
            Plus | Minus | Multiply | Divide | Modulo => {
                // Spark subtracts the wall-clock times of TIMESTAMP_NTZ mixed with TIMESTAMP,
                // reading the TIMESTAMP operand in the session time zone. Type coercion casts it
                // with `session_wall_clock`, since Arrow's cast would read it in UTC. Coerce
                // before the Arrow probe so equal units follow the same rule as different units.
                if self.op == &Minus
                    && let (Timestamp(lhs_unit, Some(_)), Timestamp(rhs_unit, None))
                    | (Timestamp(lhs_unit, None), Timestamp(rhs_unit, Some(_))) = (lhs, rhs)
                {
                    let coerced = Timestamp(timeunit_coercion(lhs_unit, rhs_unit), None);
                    let ret = self.get_result(&coerced, &coerced).map_err(|e| {
                        plan_datafusion_err!(
                        "Cannot get result type for temporal operation {coerced} {} {coerced}: {e}", self.op
                    )
                    })?;
                    return Ok(Signature {
                        lhs: coerced.clone(),
                        rhs: coerced,
                        ret,
                    });
                }
                if let Ok(ret) = self.get_result(lhs, rhs) {
                    // Temporal arithmetic, e.g. Date32 + Interval
                    Ok(Signature {
                        lhs: lhs.clone(),
                        rhs: rhs.clone(),
                        ret,
                    })
                } else if let Some((lhs, rhs)) = temporal_math_coercion(lhs, rhs) {
                    // Temporal arithmetic, e.g. Date32 + int64, Timestamp + duration, etc
                    let ret = self.get_result(&lhs, &rhs).map_err(|e| {
                        plan_datafusion_err!(
                            "Cannot get result type for temporal operation {} {} {}: {e}",
                            self.lhs,
                            self.op,
                            self.rhs
                        )
                    })?;
                    Ok(Signature { lhs, rhs, ret })
                } else if let Some(coerced) = temporal_coercion_strict_timezone(lhs, rhs) {
                    // Temporal arithmetic by first coercing to a common time representation
                    // e.g. Date32 - Timestamp
                    let ret = self.get_result(&coerced, &coerced).map_err(|e| {
                        plan_datafusion_err!(
                        "Cannot get result type for temporal operation {coerced} {} {coerced}: {e}", self.op
                    )
                    })?;
                    Ok(Signature {
                        lhs: coerced.clone(),
                        rhs: coerced,
                        ret,
                    })
                } else if let Some((lhs, rhs)) = math_decimal_coercion(lhs, rhs) {
                    // Decimal arithmetic, e.g. Decimal(10, 2) + Decimal(10, 0)
                    let ret = self.get_result(&lhs, &rhs).map_err(|e| {
                        plan_datafusion_err!(
                            "Cannot get result type for decimal operation {} {} {}: {e}",
                            self.lhs,
                            self.op,
                            self.rhs
                        )
                    })?;
                    Ok(Signature { lhs, rhs, ret })
                } else if let Some(numeric) = mathematics_numerical_coercion(lhs, rhs) {
                    // Numeric arithmetic, e.g. Int32 + Int32
                    Ok(Signature::uniform(numeric))
                } else {
                    plan_err!(
                        "Cannot coerce arithmetic expression {} {} {} to valid types",
                        self.lhs,
                        self.op,
                        self.rhs
                    )
                }
            }
            Colon => Ok(Signature {
                lhs: lhs.clone(),
                rhs: rhs.clone(),
                ret: lhs.clone(),
            }),
            IntegerDivide | Arrow | LongArrow | HashArrow | HashLongArrow | HashMinus
            | AtQuestion | Question | QuestionAnd | QuestionPipe => {
                not_impl_err!("Operator {} is not yet supported", self.op)
            }
        };
        result.map_err(|err| {
            let diagnostic =
                Diagnostic::new_error("expressions have incompatible types", self.span())
                    .with_note(format!("has type {}", self.lhs), self.lhs_spans.first())
                    .with_note(format!("has type {}", self.rhs), self.rhs_spans.first());
            err.with_diagnostic(diagnostic)
        })
    }

    /// Returns the resulting type of a binary expression evaluating the `op` with the left and right hand types
    pub fn get_result_type(&'a self) -> Result<DataType> {
        self.signature().map(|sig| sig.ret)
    }

    /// Returns the coerced input types for a binary expression evaluating the `op` with the left and right hand types
    pub fn get_input_types(&'a self) -> Result<(DataType, DataType)> {
        self.signature().map(|sig| (sig.lhs, sig.rhs))
    }
}

/// Coerces a mixed timezone-aware and timezone-naive timestamp pair to the
/// session timezone and widens both operands to the finer of the two units.
///
/// A timezone-naive timestamp does not identify an instant on its own, so
/// comparing it against a timezone-aware one has to read it in some zone.
/// Postgres and DuckDB read it in the session timezone.
fn timestamp_types_with_session_timezone(
    lhs: &DataType,
    rhs: &DataType,
    session_time_zone: Option<&str>,
) -> Option<(DataType, DataType)> {
    use DataType::Timestamp;

    let session_time_zone = session_time_zone?;
    let ((Timestamp(lhs_unit, Some(_)), Timestamp(rhs_unit, None))
    | (Timestamp(lhs_unit, None), Timestamp(rhs_unit, Some(_)))) = (lhs, rhs)
    else {
        return None;
    };
    let data_type = Timestamp(
        timeunit_coercion(lhs_unit, rhs_unit),
        Some(Arc::from(session_time_zone)),
    );

    Some((data_type.clone(), data_type))
}

// TODO Move the rest inside of BinaryTypeCoercer

/// Returns true if both operands are Date types (Date32 or Date64)
/// Used to detect Date - Date operations which should return Int64 (days difference)
fn is_date_minus_date(lhs: &DataType, rhs: &DataType) -> bool {
    matches!(
        (lhs, rhs),
        (DataType::Date32, DataType::Date32) | (DataType::Date64, DataType::Date64)
    )
}

/// Returns true for `time + interval`, `interval + time`, or `time - interval`.
///
/// These follow PostgreSQL/DuckDB semantics where the result is a `time` value
/// wrapped within the 24-hour clock, rather than being widened to an interval.
fn is_time_interval_arithmetic(lhs: &DataType, rhs: &DataType, op: &Operator) -> bool {
    use DataType::{Interval, Time32, Time64};
    match op {
        Operator::Plus => matches!(
            (lhs, rhs),
            (Time32(_) | Time64(_), Interval(_)) | (Interval(_), Time32(_) | Time64(_))
        ),
        // `interval - time` is not meaningful, so only `time - interval` is accepted.
        Operator::Minus => matches!((lhs, rhs), (Time32(_) | Time64(_), Interval(_))),
        _ => false,
    }
}

/// Coercion rules for mathematics operators between decimal and non-decimal types.
fn math_decimal_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<(DataType, DataType)> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Dictionary(_, value_type), _) => {
            let (value_type, rhs_type) = math_decimal_coercion(value_type, rhs_type)?;
            Some((value_type, rhs_type))
        }
        (_, Dictionary(_, value_type)) => {
            let (lhs_type, value_type) = math_decimal_coercion(lhs_type, value_type)?;
            Some((lhs_type, value_type))
        }
        (RunEndEncoded(_, field), _) => {
            let (value_type, rhs_type) = math_decimal_coercion(field.data_type(), rhs_type)?;
            Some((value_type, rhs_type))
        }
        (_, RunEndEncoded(_, field)) => {
            let (lhs_type, value_type) = math_decimal_coercion(lhs_type, field.data_type())?;
            Some((lhs_type, value_type))
        }
        (Null, Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _)) => {
            Some((rhs_type.clone(), rhs_type.clone()))
        }
        (Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _), Null) => {
            Some((lhs_type.clone(), lhs_type.clone()))
        }
        (Decimal32(_, _), Decimal32(_, _))
        | (Decimal64(_, _), Decimal64(_, _))
        | (Decimal128(_, _), Decimal128(_, _))
        | (Decimal256(_, _), Decimal256(_, _)) => Some((lhs_type.clone(), rhs_type.clone())),
        // Cross-variant decimal coercion - choose larger variant with appropriate precision/scale
        (lhs, rhs)
            if lhs.is_decimal()
                && rhs.is_decimal()
                && std::mem::discriminant(lhs) != std::mem::discriminant(rhs) =>
        {
            let coerced_type = get_wider_decimal_type_cross_variant(lhs_type, rhs_type)?;
            Some((coerced_type.clone(), coerced_type))
        }
        // Unlike with comparison we don't coerce to a decimal in the case of floating point
        // numbers, instead falling back to floating point arithmetic instead
        (Decimal32(_, _), Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) => {
            Some((
                lhs_type.clone(),
                coerce_numeric_type_to_decimal32(rhs_type)?,
            ))
        }
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Decimal32(_, _)) => {
            Some((
                coerce_numeric_type_to_decimal32(lhs_type)?,
                rhs_type.clone(),
            ))
        }
        (Decimal64(_, _), Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) => {
            Some((
                lhs_type.clone(),
                coerce_numeric_type_to_decimal64(rhs_type)?,
            ))
        }
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Decimal64(_, _)) => {
            Some((
                coerce_numeric_type_to_decimal64(lhs_type)?,
                rhs_type.clone(),
            ))
        }
        (Decimal128(_, _), Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) => {
            Some((
                lhs_type.clone(),
                coerce_numeric_type_to_decimal128(rhs_type)?,
            ))
        }
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Decimal128(_, _)) => {
            Some((
                coerce_numeric_type_to_decimal128(lhs_type)?,
                rhs_type.clone(),
            ))
        }
        (Decimal256(_, _), Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) => {
            Some((
                lhs_type.clone(),
                coerce_numeric_type_to_decimal256(rhs_type)?,
            ))
        }
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Decimal256(_, _)) => {
            Some((
                coerce_numeric_type_to_decimal256(lhs_type)?,
                rhs_type.clone(),
            ))
        }
        _ => None,
    }
}

/// Returns the output type of applying bitwise operations such as
/// `&`, `|`, or `xor`to arguments of `lhs_type` and `rhs_type`.
fn bitwise_coercion(left_type: &DataType, right_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    if !both_numeric_or_null_and_numeric(left_type, right_type) {
        return None;
    }

    let is_integer_dictionary =
        matches!(left_type, Dictionary(_, value_type) if value_type.is_integer());
    if left_type == right_type && (left_type.is_integer() || is_integer_dictionary) {
        return Some(left_type.clone());
    }

    match (left_type, right_type) {
        (UInt64, _) | (_, UInt64) => Some(UInt64),
        (Int64, _)
        | (_, Int64)
        | (UInt32, Int8)
        | (Int8, UInt32)
        | (UInt32, Int16)
        | (Int16, UInt32)
        | (UInt32, Int32)
        | (Int32, UInt32) => Some(Int64),
        (Int32, _)
        | (_, Int32)
        | (UInt16, Int16)
        | (Int16, UInt16)
        | (UInt16, Int8)
        | (Int8, UInt16) => Some(Int32),
        (UInt32, _) | (_, UInt32) => Some(UInt32),
        (Int16, _) | (_, Int16) | (Int8, UInt8) | (UInt8, Int8) => Some(Int16),
        (UInt16, _) | (_, UInt16) => Some(UInt16),
        (Int8, _) | (_, Int8) => Some(Int8),
        (UInt8, _) | (_, UInt8) => Some(UInt8),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
enum TypeCategory {
    Array,
    Boolean,
    Numeric,
    // String, well-defined type, but are considered as unknown type.
    DateTime,
    Composite,
    Unknown,
    NotSupported,
}

impl From<&DataType> for TypeCategory {
    fn from(data_type: &DataType) -> Self {
        match data_type {
            // Dict and REE are special types in arrow, we check the value type.
            DataType::Dictionary(_, v) => {
                let v = v.as_ref();
                TypeCategory::from(v)
            }
            DataType::RunEndEncoded(_, v) => TypeCategory::from(v.data_type()),
            _ => {
                if data_type.is_numeric() {
                    return TypeCategory::Numeric;
                }

                if *data_type == DataType::Boolean {
                    return TypeCategory::Boolean;
                }

                if matches!(
                    data_type,
                    DataType::List(_) | DataType::FixedSizeList(_, _) | DataType::LargeList(_)
                ) {
                    return TypeCategory::Array;
                }

                // It is categorized as unknown type because the type will be resolved later on
                if matches!(
                    data_type,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
                ) {
                    return TypeCategory::Unknown;
                }

                if matches!(
                    data_type,
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Time32(_)
                        | DataType::Time64(_)
                        | DataType::Timestamp(_, _)
                        | DataType::Interval(_)
                        | DataType::Duration(_)
                ) {
                    return TypeCategory::DateTime;
                }

                if matches!(
                    data_type,
                    DataType::Map(_, _) | DataType::Struct(_) | DataType::Union(_, _)
                ) {
                    return TypeCategory::Composite;
                }

                TypeCategory::NotSupported
            }
        }
    }
}

/// Coerce dissimilar data types to a single data type.
/// ARRAY literals, VALUES, COALESCE, and array concatenation are examples
/// of contexts that use this function.
/// See <https://www.postgresql.org/docs/current/typeconv-union-case.html> for more information.
/// The rules in the document provide a clue, but adhering strictly to them doesn't precisely
/// align with the behavior of Postgres. Therefore, we've made slight adjustments to the rules
/// to better match the behavior of both Postgres and DuckDB. For example, we expect adjusted
/// decimal precision and scale when coercing decimal types.
///
/// This function doesn't preserve correct field name and nullability for the struct type, we only care about data type.
///
/// Returns Option because we might want to continue on the code even if the data types are not coercible to the common type
pub fn type_union_resolution(data_types: &[DataType]) -> Option<DataType> {
    let first = data_types.first()?;

    // If all the data_types is the same return first one
    if data_types.iter().all(|t| t == first) && !crate::metadata::data_type_contains_ree_time(first)
    {
        return Some(first.clone());
    }

    // If all the data_types are null, return string
    if data_types.iter().all(|t| t == &DataType::Null) {
        return Some(DataType::Utf8View);
    }

    // Ignore Nulls, if any data_type category is not the same, return None
    let data_types_category: Vec<TypeCategory> = data_types
        .iter()
        .filter(|&t| t != &DataType::Null)
        .map(|t| t.into())
        .collect();

    if data_types_category
        .iter()
        .any(|t| t == &TypeCategory::NotSupported)
    {
        return None;
    }

    // Check if there is only one category excluding Unknown
    let categories: HashSet<TypeCategory> = HashSet::from_iter(
        data_types_category
            .iter()
            .filter(|&c| c != &TypeCategory::Unknown)
            .cloned(),
    );
    if categories.len() > 1 {
        return None;
    }

    // Ignore Nulls
    let mut candidate_type: Option<DataType> = None;
    for data_type in data_types.iter() {
        if data_type == &DataType::Null {
            continue;
        }
        if let Some(ref candidate_t) = candidate_type {
            // Find candidate type that all the data types can be coerced to
            // Follows the behavior of Postgres and DuckDB
            // Coerced type may be different from the candidate and current data type
            // For example,
            //  i64 and decimal(7, 2) are expect to get coerced type decimal(22, 2)
            //  numeric string ('1') and numeric (2) are expect to get coerced type numeric (1, 2)
            let t = type_union_resolution_coercion(data_type, candidate_t)?;
            candidate_type = Some(t);
        } else {
            candidate_type = Some(data_type.clone());
        }
    }

    candidate_type.map(|dt| {
        if crate::metadata::data_type_contains_ree_time(&dt) {
            crate::metadata::unwrap_time_encodings(&dt)
        } else {
            dt
        }
    })
}

/// Coerce `lhs_type` and `rhs_type` to a common type for [type_union_resolution]
/// See [type_union_resolution] for more information.
fn type_union_resolution_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    if lhs_type == rhs_type && !crate::metadata::data_type_contains_ree_time(lhs_type) {
        return Some(lhs_type.clone());
    }

    match (lhs_type, rhs_type) {
        (
            DataType::Dictionary(lhs_index_type, lhs_value_type),
            DataType::Dictionary(rhs_index_type, rhs_value_type),
        ) => {
            let new_index_type = type_union_resolution_coercion(lhs_index_type, rhs_index_type);
            let new_value_type = type_union_resolution_coercion(lhs_value_type, rhs_value_type);
            if let (Some(new_index_type), Some(new_value_type)) = (new_index_type, new_value_type) {
                Some(DataType::Dictionary(
                    Box::new(new_index_type),
                    Box::new(new_value_type),
                ))
            } else {
                None
            }
        }
        (DataType::Dictionary(index_type, value_type), other_type)
        | (other_type, DataType::Dictionary(index_type, value_type)) => {
            match type_union_resolution_coercion(value_type, other_type) {
                // Dict with View type is redundant, use value type instead
                // TODO: Add binary view, list view with tests
                Some(DataType::Utf8View) => Some(DataType::Utf8View),
                Some(new_value_type)
                    if crate::metadata::data_type_contains_unpackable_time(&new_value_type)
                        && (value_type.as_ref() != &new_value_type
                            || other_type != &new_value_type) =>
                {
                    Some(crate::metadata::unwrap_time_encodings(&new_value_type))
                }
                Some(new_value_type) => Some(DataType::Dictionary(
                    index_type.clone(),
                    Box::new(new_value_type),
                )),
                None => None,
            }
        }
        (DataType::RunEndEncoded(lhs_run, lhs_val), DataType::RunEndEncoded(rhs_run, rhs_val)) => {
            let new_val = type_union_resolution_coercion(lhs_val.data_type(), rhs_val.data_type())?;
            if crate::metadata::data_type_contains_unpackable_time(&new_val) {
                return Some(new_val);
            }
            let new_run = type_union_resolution_coercion(lhs_run.data_type(), rhs_run.data_type())?;
            Some(DataType::RunEndEncoded(
                Arc::new(lhs_run.as_ref().clone().with_data_type(new_run)),
                Arc::new(lhs_val.as_ref().clone().with_data_type(new_val)),
            ))
        }
        (DataType::RunEndEncoded(run, val), other) | (other, DataType::RunEndEncoded(run, val)) => {
            let new_val = type_union_resolution_coercion(val.data_type(), other)?;
            if crate::metadata::data_type_contains_unpackable_time(&new_val) {
                return Some(new_val);
            }
            Some(DataType::RunEndEncoded(
                Arc::clone(run),
                Arc::new(val.as_ref().clone().with_data_type(new_val)),
            ))
        }
        (DataType::Struct(_), DataType::Struct(_)) => {
            struct_coercion(lhs_type, rhs_type, type_union_resolution_coercion)
        }
        _ => binary_numeric_coercion(lhs_type, rhs_type)
            .or_else(|| list_coercion(lhs_type, rhs_type, type_union_resolution_coercion))
            .or_else(|| map_coercion(lhs_type, rhs_type, type_union_resolution_coercion))
            .or_else(|| temporal_coercion_nonstrict_timezone(lhs_type, rhs_type))
            .or_else(|| string_coercion(lhs_type, rhs_type))
            .or_else(|| null_coercion(lhs_type, rhs_type))
            .or_else(|| string_numeric_coercion(lhs_type, rhs_type))
            .or_else(|| binary_coercion(lhs_type, rhs_type)),
    }
}

/// Handle type union resolution including struct type and others.
pub fn try_type_union_resolution(data_types: &[DataType]) -> Result<Vec<DataType>> {
    let struct_err = match try_type_union_resolution_with_struct(data_types) {
        Ok(struct_types) => return Ok(struct_types),
        Err(e) => e,
    };

    if let Some(new_type) = type_union_resolution(data_types) {
        Ok(vec![new_type; data_types.len()])
    } else {
        exec_err!("Fail to find the coerced type, errors: {struct_err}")
    }
}

// Handle struct where we only change the data type but preserve the field name and nullability.
// Since field name is the key of the struct, so it shouldn't be updated to the common column name like "c0" or "c1"
pub fn try_type_union_resolution_with_struct(data_types: &[DataType]) -> Result<Vec<DataType>> {
    let mut keys_string: Option<String> = None;
    for data_type in data_types {
        if let DataType::Struct(fields) = data_type {
            let keys = fields.iter().map(|f| f.name()).join(",");
            if let Some(ref k) = keys_string {
                if *k != keys {
                    return exec_err!(
                        "Expect same keys for struct type but got mismatched pair {} and {}",
                        *k,
                        keys
                    );
                }
            } else {
                keys_string = Some(keys);
            }
        } else {
            return exec_err!("Expect to get struct but got {data_type}");
        }
    }

    let mut struct_types: Vec<DataType> = match data_types.first() {
        Some(DataType::Struct(fields)) => fields.iter().map(|f| f.data_type().to_owned()).collect(),
        _ => return exec_err!("Expect at least one struct data type"),
    };

    for data_type in data_types.iter().skip(1) {
        if let DataType::Struct(fields) = data_type {
            // The order of field is verified above
            for (lhs_type, rhs_type) in struct_types
                .iter_mut()
                .zip(fields.iter().map(|f| f.data_type()))
            {
                if let Some(coerced_type) = type_union_resolution_coercion(lhs_type, rhs_type) {
                    *lhs_type = coerced_type;
                } else {
                    return exec_err!(
                        "Fail to find the coerced type for {} and {}",
                        lhs_type,
                        rhs_type
                    );
                }
            }
        } else {
            return exec_err!("Expect to get struct but got {data_type}");
        }
    }

    for dt in &mut struct_types {
        if crate::metadata::data_type_contains_ree_time(dt) {
            *dt = crate::metadata::unwrap_time_encodings(dt);
        }
    }

    let mut final_struct_types = Vec::with_capacity(data_types.len());
    for s in data_types {
        let mut new_fields = Vec::with_capacity(struct_types.len());
        if let DataType::Struct(fields) = s {
            for (f, target_dt) in fields.iter().zip(&struct_types) {
                let had_ree_time = crate::metadata::data_type_contains_ree_time(f.data_type());
                let src_p = had_ree_time
                    .then(|| crate::metadata::field_time_precision(f.as_ref()))
                    .flatten();
                let nullable = if had_ree_time {
                    crate::metadata::cast_output_nullable(f.as_ref(), target_dt)
                } else {
                    f.is_nullable()
                };
                let field = Arc::unwrap_or_clone(Arc::clone(f))
                    .with_data_type(target_dt.to_owned())
                    .with_nullable(nullable);
                let field = match src_p {
                    Some(p) => crate::metadata::field_with_time_precision(field, p),
                    None => field,
                };
                new_fields.push(Arc::new(field));
            }
        }
        final_struct_types.push(DataType::Struct(new_fields.into()));
    }

    Ok(final_struct_types)
}

/// Coerce `lhs_type` and `rhs_type` to a common type for type unification
/// contexts — where two values must be brought to a common type but are not
/// being compared. Examples: UNION, CASE THEN/ELSE branches, NVL2. For other
/// contexts, [`comparison_coercion`] should typically be used instead.
///
/// The intuition is that we try to find the "widest" type that can represent
/// all values from both sides. When one side is a string and the other is
/// numeric, this prefers strings because every number has a textual
/// representation but not every string can be parsed as a number (e.g., `SELECT
/// 1 UNION SELECT 'a'` coerces both sides to a string). This is in contrast to
/// [`comparison_coercion`], which prefers numeric types so that ordering and
/// equality follow numeric semantics.
pub fn type_union_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    type_union_coercion_inner(lhs_type, rhs_type, type_union_coercion)
}

/// ANSI-aware variant of [`type_union_coercion`]: in non-ANSI mode, `TIME(0..9)` mixed with
/// `STRING` (top-level or nested inside containers) promotes to `STRING` per Spark's
/// `TypeCoercion.stringPromotion`, whereas in ANSI mode it promotes to `TIME(0..9)`.
pub fn type_union_coercion_with_ansi(
    lhs_type: &DataType,
    rhs_type: &DataType,
    ansi_mode: bool,
) -> Option<DataType> {
    if !ansi_mode {
        match (lhs_type, rhs_type) {
            (
                string @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View),
                DataType::Time32(_) | DataType::Time64(_),
            )
            | (
                DataType::Time32(_) | DataType::Time64(_),
                string @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View),
            ) => return Some(string.clone()),
            _ => {}
        }
    }
    type_union_coercion_inner(lhs_type, rhs_type, |left, right| {
        type_union_coercion_with_ansi(left, right, ansi_mode)
    })
}

/// Spark set operations unify numeric/string pairs numerically in ANSI mode and
/// keep timestamps in microseconds, including inside arrays and structs. LTZ/NTZ
/// inputs must first be aligned using the session's timestamp cast semantics.
pub fn set_operation_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
    ansi_mode: bool,
    session_timezone: &str,
) -> Option<DataType> {
    use DataType::*;

    let string_other = match (lhs_type, rhs_type) {
        (string @ (Utf8 | LargeUtf8 | Utf8View), other)
        | (other, string @ (Utf8 | LargeUtf8 | Utf8View)) => Some((string, other)),
        _ => None,
    };
    if let Some((string, other)) = string_other {
        match other {
            UInt64 if ansi_mode => return Some(UInt64),
            _ if ansi_mode && other.is_integer() => return Some(Int64),
            _ if ansi_mode && other.is_numeric() => return Some(Float64),
            Boolean if ansi_mode => return Some(Boolean),
            Binary | LargeBinary | BinaryView | FixedSizeBinary(_) if !ansi_mode => return None,
            Date32 | Date64 | Time32(_) | Time64(_) | Timestamp(_, _) if !ansi_mode => {
                return Some(string.clone());
            }
            Date32 | Date64 => return Some(Date32),
            Timestamp(_, timezone) => {
                return Some(Timestamp(
                    Microsecond,
                    timezone.as_ref().map(|_| session_timezone.into()),
                ));
            }
            _ => {}
        }
    }
    match (lhs_type, rhs_type) {
        (Date32 | Date64, Timestamp(_, timezone)) | (Timestamp(_, timezone), Date32 | Date64) => {
            Some(Timestamp(
                Microsecond,
                timezone.as_ref().map(|_| session_timezone.into()),
            ))
        }
        (Timestamp(_, Some(_)), Timestamp(_, None))
        | (Timestamp(_, None), Timestamp(_, Some(_))) => {
            Some(Timestamp(Microsecond, Some(session_timezone.into())))
        }
        _ => type_union_coercion_inner(lhs_type, rhs_type, |left, right| {
            set_operation_coercion(left, right, ansi_mode, session_timezone)
        }),
    }
}

/// Spark inline-table (`VALUES`) and `UNPIVOT` column type unification
/// (`TypeCoercion.findWiderTypeWithoutStringPromotion`).
/// Widens compatible temporal, interval, numeric, string, binary, and container types
/// (`DATE` + `TIMESTAMP_NTZ` / `TIMESTAMP`, `TIME(p1)` + `TIME(p2)`, `NULL` + any type,
/// empty `map()` + `MAP<...>`) without cross-category promotions (`DATE` + `INT`, `DATE` + `TIME`,
/// `INTERVAL YEAR` + `INTERVAL DAY`, `STRING` + non-`STRING`, or `BINARY` + `STRING`).
pub fn values_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
    session_timezone: &str,
) -> Option<DataType> {
    if lhs_type.equals_datatype(rhs_type)
        && crate::data_type::data_types_have_aligned_struct_names(lhs_type, rhs_type)
        && !crate::metadata::data_type_contains_ree_time(lhs_type)
    {
        return coerced_nested_type(lhs_type.clone(), lhs_type, rhs_type);
    }
    let recurse =
        |left: &DataType, right: &DataType| values_coercion(left, right, session_timezone);
    dictionary_coercion(lhs_type, rhs_type, true, recurse)
        .or_else(|| ree_coercion(lhs_type, rhs_type, true, recurse))
        .or_else(|| null_coercion(lhs_type, rhs_type))
        .or_else(|| binary_numeric_coercion(lhs_type, rhs_type))
        .or_else(|| values_temporal_coercion(lhs_type, rhs_type, Some(session_timezone)))
        .or_else(|| string_coercion(lhs_type, rhs_type))
        .or_else(|| pure_binary_coercion(lhs_type, rhs_type))
        .or_else(|| list_coercion(lhs_type, rhs_type, recurse))
        .or_else(|| struct_coercion(lhs_type, rhs_type, recurse))
        .or_else(|| map_coercion(lhs_type, rhs_type, recurse))
        .and_then(|target| coerced_nested_type(target, lhs_type, rhs_type))
}

pub fn values_temporal_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
    session_timezone: Option<&str>,
) -> Option<DataType> {
    use DataType::*;

    match (lhs_type, rhs_type) {
        (Date32, Date32) => Some(Date32),
        (Date64, Date64) => Some(Date64),
        (Date32, Date64) | (Date64, Date32) => Some(Date64),
        (Timestamp(u1, tz1), Timestamp(u2, tz2)) => {
            let unit = timeunit_coercion(u1, u2);
            let tz = match (tz1, tz2) {
                (Some(l), Some(r)) if l == r => Some(Arc::clone(l)),
                (Some(l), Some(_)) => {
                    Some(session_timezone.map_or_else(|| Arc::clone(l), Arc::from))
                }
                (Some(existing), None) | (None, Some(existing)) => {
                    Some(session_timezone.map_or_else(|| Arc::clone(existing), Arc::from))
                }
                (None, None) => None,
            };
            Some(Timestamp(unit, tz))
        }
        (Date32 | Date64, Timestamp(u, tz)) | (Timestamp(u, tz), Date32 | Date64) => {
            Some(Timestamp(
                timeunit_coercion(&TimeUnit::Microsecond, u),
                tz.as_ref().map(|existing| {
                    session_timezone.map_or_else(|| Arc::clone(existing), Arc::from)
                }),
            ))
        }
        (Time32(_) | Time64(_), Time32(_) | Time64(_)) => time_coercion(lhs_type, rhs_type),
        (Duration(u1), Duration(u2)) => Some(Duration(timeunit_coercion(u1, u2))),
        (Interval(u1), Interval(u2)) if u1 == u2 => Some(Interval(*u1)),
        _ => None,
    }
}

pub fn pure_binary_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use DataType::*;

    match (lhs_type, rhs_type) {
        (BinaryView, Binary | LargeBinary | BinaryView | FixedSizeBinary(_))
        | (Binary | LargeBinary | FixedSizeBinary(_), BinaryView) => Some(BinaryView),
        (LargeBinary, Binary | LargeBinary | FixedSizeBinary(_))
        | (Binary | FixedSizeBinary(_), LargeBinary) => Some(LargeBinary),
        (FixedSizeBinary(l), FixedSizeBinary(r)) if l == r => Some(FixedSizeBinary(*l)),
        (Binary | FixedSizeBinary(_), Binary | FixedSizeBinary(_)) => Some(Binary),
        _ => None,
    }
}

fn type_union_coercion_inner<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    if lhs_type.equals_datatype(rhs_type)
        && crate::data_type::data_types_have_aligned_struct_names(lhs_type, rhs_type)
        && !crate::metadata::data_type_contains_ree_time(lhs_type)
    {
        return coerced_nested_type(lhs_type.clone(), lhs_type, rhs_type);
    }
    binary_numeric_coercion(lhs_type, rhs_type)
        .or_else(|| dictionary_coercion(lhs_type, rhs_type, true, coerce_fn))
        .or_else(|| ree_coercion(lhs_type, rhs_type, true, coerce_fn))
        .or_else(|| temporal_coercion_nonstrict_timezone(lhs_type, rhs_type))
        .or_else(|| string_coercion(lhs_type, rhs_type))
        .or_else(|| list_coercion(lhs_type, rhs_type, coerce_fn))
        .or_else(|| null_coercion(lhs_type, rhs_type))
        .or_else(|| string_numeric_union_coercion(lhs_type, rhs_type))
        .or_else(|| string_temporal_coercion(lhs_type, rhs_type))
        .or_else(|| binary_coercion(lhs_type, rhs_type))
        .or_else(|| struct_coercion(lhs_type, rhs_type, coerce_fn))
        .or_else(|| map_coercion(lhs_type, rhs_type, coerce_fn))
        .and_then(|target| coerced_nested_type(target, lhs_type, rhs_type))
}

/// Retain physical coercion while resolving nested logical identity from both inputs.
fn coerced_nested_type(target: DataType, lhs: &DataType, rhs: &DataType) -> Option<DataType> {
    if lhs == rhs && target == *lhs {
        return Some(target);
    }
    let lhs = Field::new("", lhs.clone(), true);
    let rhs = Field::new("", rhs.clone(), true);
    if !crate::uuid::contains_uuid(&lhs)
        && !crate::uuid::contains_uuid(&rhs)
        && !crate::metadata::contains_time_precision_metadata(&lhs)
        && !crate::metadata::contains_time_precision_metadata(&rhs)
    {
        return Some(target);
    }
    crate::metadata::coerced_type_field(&Field::new("", target, true), &[&lhs, &rhs])
        .ok()
        .map(|field| field.data_type().clone())
}

/// Coerce `lhs_type` and `rhs_type` to a common type for comparison
/// contexts — any context where two values are compared rather than
/// unified. This includes binary comparison operators, IN lists,
/// CASE/WHEN conditions, and BETWEEN.
///
/// When the two types differ, this function determines the common type
/// to cast to.
///
/// # Numeric comparisons
///
/// The lower precision type is widened to the higher precision type
/// (e.g., `Int32` vs `Int64` → `Int64`).
///
/// # Numeric / String comparisons
///
/// Prefers the numeric type (e.g., `'2' > 1` where `1` is `Int32` coerces
/// `'2'` to `Int32`).
///
/// For type unification contexts (UNION, CASE THEN/ELSE), use
/// [`type_union_coercion`] instead.
pub fn comparison_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    comparison_coercion_inner(lhs_type, rhs_type, comparison_coercion)
}

fn comparison_coercion_inner<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    if lhs_type.equals_datatype(rhs_type)
        && crate::data_type::data_types_have_aligned_struct_names(lhs_type, rhs_type)
        && !crate::metadata::data_type_contains_ree_time(lhs_type)
    {
        // Physical equality does not imply agreement on nested logical types.
        return coerced_nested_type(lhs_type.clone(), lhs_type, rhs_type);
    }
    binary_numeric_coercion(lhs_type, rhs_type)
        .or_else(|| dictionary_coercion(lhs_type, rhs_type, true, coerce_fn))
        .or_else(|| ree_coercion(lhs_type, rhs_type, true, coerce_fn))
        .or_else(|| temporal_coercion_nonstrict_timezone(lhs_type, rhs_type))
        .or_else(|| string_coercion(lhs_type, rhs_type))
        .or_else(|| list_coercion(lhs_type, rhs_type, coerce_fn))
        .or_else(|| null_coercion(lhs_type, rhs_type))
        .or_else(|| string_numeric_coercion(lhs_type, rhs_type))
        .or_else(|| string_temporal_coercion(lhs_type, rhs_type))
        .or_else(|| binary_coercion(lhs_type, rhs_type))
        .or_else(|| struct_coercion(lhs_type, rhs_type, coerce_fn))
        .or_else(|| map_coercion(lhs_type, rhs_type, coerce_fn))
        .or_else(|| union_coercion(lhs_type, rhs_type))
        .and_then(|target| coerced_nested_type(target, lhs_type, rhs_type))
}

fn comparison_coercion_with_session_timezone_inner(
    lhs_type: &DataType,
    rhs_type: &DataType,
    session_time_zone: Option<&str>,
) -> Option<DataType> {
    timestamp_types_with_session_timezone(lhs_type, rhs_type, session_time_zone)
        .map(|(lhs_type, _)| lhs_type)
        .or_else(|| {
            comparison_coercion_inner(lhs_type, rhs_type, |lhs_type, rhs_type| {
                comparison_coercion_with_session_timezone_inner(
                    lhs_type,
                    rhs_type,
                    session_time_zone,
                )
            })
        })
}

/// Returns the common type for the non-binary comparison expressions
/// (`IN`, `BETWEEN`, `CASE x WHEN`, `IN (<subquery>)`, `= ANY/ALL`), using the
/// same rules as `=` itself so they cannot disagree with it.
///
/// `session_time_zone` is the label of the Spark session time zone; see
/// [`BinaryTypeCoercer::with_session_time_zone`].
///
/// The session timezone is applied recursively to timestamps inside dictionary,
/// run-end encoded, list, struct, and map types.
pub fn comparison_coercion_with_session_timezone(
    lhs_type: &DataType,
    rhs_type: &DataType,
    session_time_zone: Option<&str>,
) -> Option<DataType> {
    BinaryTypeCoercer::new(lhs_type, &Operator::Eq, rhs_type)
        .with_session_time_zone(session_time_zone)
        .get_input_types()
        .ok()
        .map(|(lhs_type, _)| lhs_type)
}

/// Coerce a numeric/string pair to the numeric type.
///
/// Used by [`comparison_coercion`].
fn string_numeric_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (lhs, Utf8 | LargeUtf8 | Utf8View) if lhs.is_numeric() => Some(lhs.clone()),
        (Utf8 | LargeUtf8 | Utf8View, rhs) if rhs.is_numeric() => Some(rhs.clone()),
        _ => None,
    }
}

/// Coerce a numeric/string pair to the string type.
///
/// Used by [`type_union_coercion`].
fn string_numeric_union_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (lhs @ (Utf8 | LargeUtf8 | Utf8View), _) if rhs_type.is_numeric() => Some(lhs.clone()),
        (_, rhs @ (Utf8 | LargeUtf8 | Utf8View)) if lhs_type.is_numeric() => Some(rhs.clone()),
        _ => None,
    }
}

/// Coerce `lhs_type` and `rhs_type` to a common type for the purposes of a comparison operation
/// where one is temporal and one is `Utf8View`/`Utf8`/`LargeUtf8`.
///
/// Note this cannot be performed in case of arithmetic as there is insufficient information
/// to correctly determine the type of argument. Consider
///
/// ```sql
/// timestamp > now() - '1 month'
/// interval > now() - '1970-01-2021'
/// ```
///
/// In the absence of a full type inference system, we can't determine the correct type
/// to parse the string argument.
fn string_temporal_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    fn match_rule(l: &DataType, r: &DataType) -> Option<DataType> {
        match (l, r) {
            // Coerce Utf8View/Utf8/LargeUtf8 to Date32/Date64/Time32/Time64/Timestamp
            (Utf8, temporal) | (LargeUtf8, temporal) | (Utf8View, temporal) => match temporal {
                Date32 | Date64 => Some(temporal.clone()),
                Time32(_) | Time64(_) => {
                    if is_time_with_valid_unit(temporal) {
                        Some(temporal.to_owned())
                    } else {
                        None
                    }
                }
                Timestamp(_, tz) => Some(Timestamp(Nanosecond, tz.clone())),
                _ => None,
            },
            _ => None,
        }
    }

    match_rule(lhs_type, rhs_type).or_else(|| match_rule(rhs_type, lhs_type))
}

/// Coerce `lhs_type` and `rhs_type` to a common type where both are numeric
pub fn binary_numeric_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    if !lhs_type.is_numeric() || !rhs_type.is_numeric() {
        return None;
    }

    // same type => all good
    if lhs_type == rhs_type {
        return Some(lhs_type.clone());
    }

    if let Some(t) = decimal_coercion(lhs_type, rhs_type) {
        return Some(t);
    }

    numerical_coercion(lhs_type, rhs_type)
}

/// Decimal coercion rules.
pub fn decimal_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    // Prefer decimal data type over floating point for comparison operation
    match (lhs_type, rhs_type) {
        // Same decimal types
        (lhs_type, rhs_type)
            if lhs_type.is_decimal()
                && rhs_type.is_decimal()
                && std::mem::discriminant(lhs_type) == std::mem::discriminant(rhs_type) =>
        {
            get_wider_decimal_type(lhs_type, rhs_type)
        }
        // Mismatched decimal types
        (lhs_type, rhs_type)
            if lhs_type.is_decimal()
                && rhs_type.is_decimal()
                && std::mem::discriminant(lhs_type) != std::mem::discriminant(rhs_type) =>
        {
            get_wider_decimal_type_cross_variant(lhs_type, rhs_type)
        }
        // Decimal + non-decimal types
        (Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _), _) => {
            get_common_decimal_type(lhs_type, rhs_type)
        }
        (_, Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _)) => {
            get_common_decimal_type(rhs_type, lhs_type)
        }
        (_, _) => None,
    }
}
/// Handle cross-variant decimal widening by choosing the larger variant
fn get_wider_decimal_type_cross_variant(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    let (p1, s1) = match lhs_type {
        Decimal32(p, s) => (*p, *s),
        Decimal64(p, s) => (*p, *s),
        Decimal128(p, s) => (*p, *s),
        Decimal256(p, s) => (*p, *s),
        _ => return None,
    };

    let (p2, s2) = match rhs_type {
        Decimal32(p, s) => (*p, *s),
        Decimal64(p, s) => (*p, *s),
        Decimal128(p, s) => (*p, *s),
        Decimal256(p, s) => (*p, *s),
        _ => return None,
    };

    // max(s1, s2) + max(p1-s1, p2-s2), max(s1, s2)
    let s = s1.max(s2);
    let required_precision = required_decimal_precision(p1, s1, p2, s2);

    // Choose the larger variant between the two input types, while making sure we don't overflow the precision.
    match (lhs_type, rhs_type) {
        (Decimal32(_, _), Decimal64(_, _)) | (Decimal64(_, _), Decimal32(_, _))
            if required_precision <= DECIMAL64_MAX_PRECISION =>
        {
            Some(Decimal64(required_precision, s))
        }
        (Decimal32(_, _), Decimal128(_, _))
        | (Decimal128(_, _), Decimal32(_, _))
        | (Decimal64(_, _), Decimal128(_, _))
        | (Decimal128(_, _), Decimal64(_, _))
            if required_precision <= DECIMAL128_MAX_PRECISION =>
        {
            Some(Decimal128(required_precision, s))
        }
        (Decimal32(_, _), Decimal256(_, _))
        | (Decimal256(_, _), Decimal32(_, _))
        | (Decimal64(_, _), Decimal256(_, _))
        | (Decimal256(_, _), Decimal64(_, _))
        | (Decimal128(_, _), Decimal256(_, _))
        | (Decimal256(_, _), Decimal128(_, _))
            if required_precision <= DECIMAL256_MAX_PRECISION =>
        {
            Some(Decimal256(required_precision, s))
        }
        _ => None,
    }
}

/// Coerce `lhs_type` and `rhs_type` to a common type.
fn get_common_decimal_type(decimal_type: &DataType, other_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match decimal_type {
        Decimal32(_, _) => {
            let other_decimal_type = coerce_numeric_type_to_decimal32(other_type)?;
            get_wider_decimal_type(decimal_type, &other_decimal_type)
        }
        Decimal64(_, _) => {
            let other_decimal_type = coerce_numeric_type_to_decimal64(other_type)?;
            get_wider_decimal_type(decimal_type, &other_decimal_type)
        }
        Decimal128(_, _) => {
            let other_decimal_type = coerce_numeric_type_to_decimal128(other_type)?;
            get_wider_decimal_type(decimal_type, &other_decimal_type)
        }
        Decimal256(_, _) => {
            let other_decimal_type = coerce_numeric_type_to_decimal256(other_type)?;
            get_wider_decimal_type(decimal_type, &other_decimal_type)
        }
        _ => None,
    }
}

/// Returns a decimal [`DataType`] variant that can store any value from either
/// `lhs_decimal_type` and `rhs_decimal_type`
///
/// The result decimal type is `(max(s1, s2) + max(p1-s1, p2-s2), max(s1, s2))`.
fn get_wider_decimal_type(lhs_decimal_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    match (lhs_decimal_type, rhs_type) {
        (DataType::Decimal32(p1, s1), DataType::Decimal32(p2, s2)) => {
            let s = *s1.max(s2);
            Some(create_decimal32_type(
                required_decimal_precision(*p1, *s1, *p2, *s2),
                s,
            ))
        }
        (DataType::Decimal64(p1, s1), DataType::Decimal64(p2, s2)) => {
            let s = *s1.max(s2);
            Some(create_decimal64_type(
                required_decimal_precision(*p1, *s1, *p2, *s2),
                s,
            ))
        }
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) => {
            let s = *s1.max(s2);
            Some(create_decimal128_type(
                required_decimal_precision(*p1, *s1, *p2, *s2),
                s,
            ))
        }
        (DataType::Decimal256(p1, s1), DataType::Decimal256(p2, s2)) => {
            let s = *s1.max(s2);
            Some(create_decimal256_type(
                required_decimal_precision(*p1, *s1, *p2, *s2),
                s,
            ))
        }
        (_, _) => None,
    }
}

/// Computes `max(s1, s2) + max(p1 - s1, p2 - s2)`: the precision needed to hold
/// any value of either decimal type.
///
/// The intermediate values do not fit in `i8` (the type of a decimal scale):
/// `Decimal256` allows a precision and a scale of up to 76, so `p1 - s1` can
/// reach 152 and the sum can reach 228. Computing this in `i8` panics with
/// "attempt to add with overflow" in debug builds, so widen to `i32` and
/// saturate into `u8` instead. Callers then either clamp the result to the
/// variant's maximum precision (`create_decimal*_type`) or reject it.
fn required_decimal_precision(p1: u8, s1: i8, p2: u8, s2: i8) -> u8 {
    let s = s1.max(s2) as i32;
    let range = (p1 as i32 - s1 as i32).max(p2 as i32 - s2 as i32);
    (range + s).clamp(0, u8::MAX as i32) as u8
}

/// Convert the numeric data type to the decimal data type.
/// We support signed and unsigned integer types and floating-point type.
fn coerce_numeric_type_to_decimal32(numeric_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    // This conversion rule is from spark
    // https://github.com/apache/spark/blob/1c81ad20296d34f137238dadd67cc6ae405944eb/sql/catalyst/src/main/scala/org/apache/spark/sql/types/DecimalType.scala#L127
    match numeric_type {
        Int8 | UInt8 => Some(Decimal32(3, 0)),
        Int16 | UInt16 => Some(Decimal32(5, 0)),
        // TODO if we convert the floating-point data to the decimal type, it maybe overflow.
        Float16 => Some(Decimal32(6, 3)),
        _ => None,
    }
}

/// Convert the numeric data type to the decimal data type.
/// We support signed and unsigned integer types and floating-point type.
fn coerce_numeric_type_to_decimal64(numeric_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    // This conversion rule is from spark
    // https://github.com/apache/spark/blob/1c81ad20296d34f137238dadd67cc6ae405944eb/sql/catalyst/src/main/scala/org/apache/spark/sql/types/DecimalType.scala#L127
    match numeric_type {
        Int8 | UInt8 => Some(Decimal64(3, 0)),
        Int16 | UInt16 => Some(Decimal64(5, 0)),
        Int32 | UInt32 => Some(Decimal64(10, 0)),
        // TODO if we convert the floating-point data to the decimal type, it maybe overflow.
        Float16 => Some(Decimal64(6, 3)),
        Float32 => Some(Decimal64(14, 7)),
        _ => None,
    }
}

/// Convert the numeric data type to the decimal data type.
/// We support signed and unsigned integer types and floating-point type.
fn coerce_numeric_type_to_decimal128(numeric_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    // This conversion rule is from spark
    // https://github.com/apache/spark/blob/1c81ad20296d34f137238dadd67cc6ae405944eb/sql/catalyst/src/main/scala/org/apache/spark/sql/types/DecimalType.scala#L127
    match numeric_type {
        Int8 | UInt8 => Some(Decimal128(3, 0)),
        Int16 | UInt16 => Some(Decimal128(5, 0)),
        Int32 | UInt32 => Some(Decimal128(10, 0)),
        Int64 | UInt64 => Some(Decimal128(20, 0)),
        // TODO if we convert the floating-point data to the decimal type, it maybe overflow.
        Float16 => Some(Decimal128(6, 3)),
        Float32 => Some(Decimal128(14, 7)),
        Float64 => Some(Decimal128(30, 15)),
        _ => None,
    }
}

/// Convert the numeric data type to the decimal data type.
/// We support signed and unsigned integer types and floating-point type.
fn coerce_numeric_type_to_decimal256(numeric_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    // This conversion rule is from spark
    // https://github.com/apache/spark/blob/1c81ad20296d34f137238dadd67cc6ae405944eb/sql/catalyst/src/main/scala/org/apache/spark/sql/types/DecimalType.scala#L127
    match numeric_type {
        Int8 | UInt8 => Some(Decimal256(3, 0)),
        Int16 | UInt16 => Some(Decimal256(5, 0)),
        Int32 | UInt32 => Some(Decimal256(10, 0)),
        Int64 | UInt64 => Some(Decimal256(20, 0)),
        // TODO if we convert the floating-point data to the decimal type, it maybe overflow.
        Float16 => Some(Decimal256(6, 3)),
        Float32 => Some(Decimal256(14, 7)),
        Float64 => Some(Decimal256(30, 15)),
        _ => None,
    }
}

/// Coerce two struct types by recursively coercing their fields using
/// `coerce_fn` (either [`comparison_coercion`] or [`type_union_coercion`]).
fn struct_coercion<F>(lhs_type: &DataType, rhs_type: &DataType, coerce_fn: F) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Struct(lhs_fields), Struct(rhs_fields)) => {
            // Field count must match for coercion
            if lhs_fields.len() != rhs_fields.len() {
                return None;
            }

            // If the two structs have exactly the same set of field names (possibly in
            // different order), prefer name-based coercion. Otherwise fall back to
            // positional coercion which preserves backward compatibility.
            //
            // Name-based coercion is used in:
            // 1. Array construction: [s1, s2] where s1 and s2 have reordered fields
            // 2. UNION operations: different field orders unified by name
            // 3. VALUES clauses: heterogeneous struct rows unified by field name
            // 4. JOIN conditions: structs with matching field names
            // 5. Window functions: partitions/orders by struct fields
            // 6. Aggregate functions: collecting structs with reordered fields
            //
            // See docs/source/user-guide/sql/struct_coercion.md for detailed examples.
            if crate::data_type::struct_names_same_unique_set(lhs_fields, rhs_fields) {
                return coerce_struct_by_name(lhs_fields, rhs_fields, coerce_fn);
            }
            if crate::data_type::has_aligned_field_names(lhs_fields, rhs_fields) {
                return coerce_struct_by_position(lhs_fields, rhs_fields, coerce_fn);
            }

            None
        }
        _ => None,
    }
}

/// Returns `true` when casting a non-null leaf value from `from` to `to` can yield `NULL`
/// (matching Spark's `Cast.forceNullable` for `StringType -> non-string/non-binary` inside
/// complex types, and accounting for inner nulls exposed when unpacking `Dictionary` or
/// `RunEndEncoded` fields).
pub(crate) fn cast_may_produce_null(from: &DataType, to: &DataType) -> bool {
    if crate::data_type::union_cast_may_produce_null(from, to) {
        return true;
    }
    if !matches!(to, DataType::Dictionary(..) | DataType::RunEndEncoded(..))
        && crate::data_type::unpacked_values_nullable(from)
    {
        return true;
    }
    let from_leaf = crate::data_type::unwrap_dictionary_and_ree(from);
    let to_leaf = crate::data_type::unwrap_dictionary_and_ree(to);
    if from_leaf == to_leaf || from_leaf.is_null() || to_leaf.is_null() {
        return false;
    }
    from_leaf.is_string()
        && !to_leaf.is_string()
        && !matches!(
            to_leaf,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
}

/// Coerce two structs by matching fields by name using `coerce_fn`.
/// Assumes both structs have unique field names with matching name sets.
fn coerce_struct_by_name<F>(
    lhs_fields: &Fields,
    rhs_fields: &Fields,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;

    let rhs_by_name: HashMap<&str, &FieldRef> =
        rhs_fields.iter().map(|f| (f.name().as_str(), f)).collect();

    let mut coerced: Vec<FieldRef> = Vec::with_capacity(lhs_fields.len());

    for lhs in lhs_fields.iter() {
        let rhs = rhs_by_name.get(lhs.name().as_str())?;
        let coerced_type = coerce_fn(lhs.data_type(), rhs.data_type())?;
        let is_nullable = lhs.is_nullable()
            || rhs.is_nullable()
            || cast_may_produce_null(lhs.data_type(), &coerced_type)
            || cast_may_produce_null(rhs.data_type(), &coerced_type);
        coerced.push(Arc::new(Field::new(
            lhs.name().clone(),
            coerced_type,
            is_nullable,
        )));
    }

    Some(Struct(coerced.into()))
}

/// Coerce two structs positionally (left-to-right) using `coerce_fn`.
/// Preserves field names from the left struct and uses combined nullability.
fn coerce_struct_by_position<F>(
    lhs_fields: &Fields,
    rhs_fields: &Fields,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;

    // First coerce individual types; fail early if any pair cannot be coerced.
    let coerced_types: Vec<DataType> = lhs_fields
        .iter()
        .zip(rhs_fields.iter())
        .map(|(l, r)| coerce_fn(l.data_type(), r.data_type()))
        .collect::<Option<Vec<DataType>>>()?;

    // Build final fields preserving left-side names and combined nullability.
    let orig_pairs = lhs_fields.iter().zip(rhs_fields.iter());
    let fields: Vec<FieldRef> = coerced_types
        .into_iter()
        .zip(orig_pairs)
        .map(|(datatype, (lhs, rhs))| coerce_fields(datatype, lhs, rhs))
        .collect();

    Some(Struct(fields.into()))
}

/// returns the result of coercing two fields to a common type
fn coerce_fields(common_type: DataType, lhs: &FieldRef, rhs: &FieldRef) -> FieldRef {
    let is_nullable = lhs.is_nullable()
        || rhs.is_nullable()
        || cast_may_produce_null(lhs.data_type(), &common_type)
        || cast_may_produce_null(rhs.data_type(), &common_type);
    let name = lhs.name(); // pick the name from the left field
    Arc::new(Field::new(name, common_type, is_nullable))
}

/// Coerce two Map types by coercing their inner entry fields using
/// `coerce_fn` (either [`comparison_coercion`] or [`type_union_coercion`]).
fn map_coercion<F>(lhs_type: &DataType, rhs_type: &DataType, coerce_fn: F) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (Map(lhs_field, lhs_ordered), Map(rhs_field, rhs_ordered)) => {
            let preserve_identical_key = *lhs_ordered
                || *rhs_ordered
                || datafusion_common::nested_struct::requires_nested_struct_cast(
                    lhs_type, rhs_type,
                );
            let (key_value_type, key_nullable) = if let (Struct(lhs_kv), Struct(rhs_kv)) =
                (lhs_field.data_type(), rhs_field.data_type())
                && let ([lk, lv], [rk, rv]) = (lhs_kv.as_ref(), rhs_kv.as_ref())
            {
                let key_nullable = lk.is_nullable() || rk.is_nullable();
                if preserve_identical_key && lk.data_type() == rk.data_type() {
                    let coerced_val_dt = coerce_fn(lv.data_type(), rv.data_type())?;
                    let coerced_val = coerce_fields(coerced_val_dt, lv, rv);
                    let fixed_key = Arc::new(lk.as_ref().clone().with_nullable(key_nullable));
                    (Struct(vec![fixed_key, coerced_val].into()), key_nullable)
                } else {
                    (
                        coerce_struct_by_position(lhs_kv, rhs_kv, coerce_fn)?,
                        key_nullable,
                    )
                }
            } else {
                (
                    struct_coercion(lhs_field.data_type(), rhs_field.data_type(), coerce_fn)?,
                    false,
                )
            };
            let entries = crate::data_type::normalize_map_entries_nullability(
                (**lhs_field).clone().with_data_type(key_value_type),
                key_nullable,
            );
            Some(Map(Arc::new(entries), *lhs_ordered && *rhs_ordered))
        }
        _ => None,
    }
}

/// Widens a `Time32`/`Time64` target type against the single variant that Arrow's
/// `union_extract_by_type` selects from `data_type` (recursing through `Dictionary`,
/// `RunEndEncoded`, and nested `Union` layers) so coercing a `Union` with a narrower `TIME` type
/// never truncates the selected higher-precision `TIME` variant and never switches to a different
/// union variant.
pub fn widen_time_with_union_variants(target: &DataType, data_type: &DataType) -> Option<DataType> {
    match crate::data_type::unwrap_dictionary_and_ree(data_type) {
        leaf @ (DataType::Time32(_) | DataType::Time64(_)) => time_coercion(target, leaf),
        DataType::Union(fields, _) => {
            let (selected_id, selected_field) =
                crate::data_type::resolve_union_cast_variant(fields, target)?;
            let widened = widen_time_with_union_variants(target, selected_field.data_type())?;
            if crate::data_type::resolve_union_cast_variant(fields, &widened)
                .is_some_and(|(id, _)| id == selected_id)
            {
                Some(widened)
            } else {
                Some(target.clone())
            }
        }
        _ => Some(target.clone()),
    }
}

/// Widens a `Time32`/`Time64` target type against all `unions` in lockstep until fixed point
/// (at most 4 iterations across `s < ms < us < ns`), so n-ary coercion is permutation-invariant
/// and never truncates a selected `TIME` variant from any union.
pub fn widen_time_with_unions(unions: &[&DataType], target: &DataType) -> Option<DataType> {
    if !matches!(target, DataType::Time32(_) | DataType::Time64(_)) {
        return Some(target.clone());
    }
    let mut current = target.clone();
    loop {
        let mut next = current.clone();
        for u in unions {
            let widened = widen_time_with_union_variants(&current, u)?;
            next = time_coercion(&next, &widened)?;
        }
        if next == current {
            return Some(current);
        }
        current = next;
    }
}

/// Computes the common comparison type across `types` using
/// [`comparison_coercion_with_session_timezone`].
///
/// When `types` mixes `Union` (or `Dictionary`/`RunEndEncoded`-wrapped `Union`) inputs with
/// non-`Union`, non-`Null` inputs, folds the non-`Union` inputs first, widens any resulting
/// `Time32`/`Time64` target in lockstep across all `Union` inputs via [`widen_time_with_unions`],
/// and verifies every `Union` input can be coerced to that target.
pub fn widen_comparison_types_with_unions(
    types: &[&DataType],
    session_timezone: Option<&str>,
) -> Option<DataType> {
    let (first, rest) = types.split_first()?;
    let (unions, non_unions): (Vec<&DataType>, Vec<&DataType>) = types
        .iter()
        .copied()
        .filter(|dt| !crate::data_type::unwrap_dictionary_and_ree(dt).is_null())
        .partition(|dt| {
            matches!(
                crate::data_type::unwrap_dictionary_and_ree(dt),
                DataType::Union(_, _)
            )
        });
    if !unions.is_empty() && !non_unions.is_empty() {
        let (nu_first, nu_rest) = non_unions.split_first()?;
        let base_target = nu_rest.iter().try_fold((*nu_first).clone(), |acc, dt| {
            comparison_coercion_with_session_timezone(&acc, dt, session_timezone)
        })?;
        // Coercing a Union with a Dictionary/REE-encoded non-Union unwraps the outer encoding
        // (matching binary `comparison_coercion`), so resolve against the unwrapped leaf first.
        let unwrapped_target = crate::data_type::unwrap_dictionary_and_ree(&base_target);
        let target = widen_time_with_unions(&unions, unwrapped_target)?;
        if types
            .iter()
            .any(|dt| crate::data_type::unwrap_dictionary_and_ree(dt).is_null())
            && comparison_coercion_with_session_timezone(&DataType::Null, &target, session_timezone)
                .is_none()
        {
            return None;
        }
        return unions
            .iter()
            .all(|u| {
                comparison_coercion_with_session_timezone(u, &target, session_timezone)
                    .is_some_and(|coerced| coerced.equals_datatype(&target))
            })
            .then_some(target);
    }
    rest.iter().try_fold((*first).clone(), |acc, dt| {
        comparison_coercion_with_session_timezone(&acc, dt, session_timezone)
    })
}

/// Coerce a Union and an "opaque" (non-Union) type for comparison.
///
/// the resulting type is the opaque scalar type (widened across `Time32`/`Time64` union
/// variants when `opaque` is a `TIME` type) whenever any union variant can be cast to it. at
/// execution time, arrow's `cast(Union -> T)` extracts values from the matching variant; rows
/// whose active variant cannot be cast to `T` become NULL.
///
/// Identical union types are already handled by the `equals_datatype` fast path
/// in [`comparison_coercion`]; coercing between two different union types is not
/// supported.
fn union_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (union_dt @ Union(fields, _), opaque) | (opaque, union_dt @ Union(fields, _)) => {
            if matches!(opaque, Time32(_) | Time64(_)) {
                let target = widen_time_with_union_variants(opaque, union_dt)?;
                return (can_cast_types(union_dt, &target) && can_cast_types(opaque, &target))
                    .then_some(target);
            }
            fields
                .iter()
                .any(|(_, f)| can_cast_types(f.data_type(), opaque))
                .then(|| opaque.clone())
        }
        _ => None,
    }
}

/// Returns the output type of applying mathematics operations such as
/// `+` to arguments of `lhs_type` and `rhs_type`.
fn mathematics_numerical_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    // Error on any non-numeric type
    if !both_numeric_or_null_and_numeric(lhs_type, rhs_type) {
        return None;
    }

    // These are ordered from most informative to least informative so
    // that the coercion removes the least amount of information
    match (lhs_type, rhs_type) {
        (Dictionary(_, lhs_value_type), Dictionary(_, rhs_value_type)) => {
            mathematics_numerical_coercion(lhs_value_type, rhs_value_type)
        }
        (Dictionary(_, value_type), _) => mathematics_numerical_coercion(value_type, rhs_type),
        (_, Dictionary(_, value_type)) => mathematics_numerical_coercion(lhs_type, value_type),
        (RunEndEncoded(_, lhs_field), RunEndEncoded(_, rhs_field)) => {
            mathematics_numerical_coercion(lhs_field.data_type(), rhs_field.data_type())
        }
        (RunEndEncoded(_, field), _) => mathematics_numerical_coercion(field.data_type(), rhs_type),
        (_, RunEndEncoded(_, field)) => mathematics_numerical_coercion(lhs_type, field.data_type()),
        _ => numerical_coercion(lhs_type, rhs_type),
    }
}

/// A common set of numerical coercions that are applied for mathematical and binary ops
/// to `lhs_type` and `rhs_type`.
fn numerical_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Float64, _) | (_, Float64) => Some(Float64),
        (_, Float32) | (Float32, _) => Some(Float32),
        (_, Float16) | (Float16, _) => Some(Float16),
        // The following match arms encode the following logic: Given the two
        // integral types, we choose the narrowest possible integral type that
        // accommodates all values of both types. Note that to avoid information
        // loss when combining UInt64 with signed integers we use Decimal128(20, 0).
        (UInt64, Int64 | Int32 | Int16 | Int8) | (Int64 | Int32 | Int16 | Int8, UInt64) => {
            Some(Decimal128(20, 0))
        }
        (UInt64, _) | (_, UInt64) => Some(UInt64),
        (Int64, _)
        | (_, Int64)
        | (UInt32, Int32 | Int16 | Int8)
        | (Int32 | Int16 | Int8, UInt32) => Some(Int64),
        (UInt32, _) | (_, UInt32) => Some(UInt32),
        (Int32, _) | (_, Int32) | (UInt16, Int16 | Int8) | (Int16 | Int8, UInt16) => Some(Int32),
        (UInt16, _) | (_, UInt16) => Some(UInt16),
        (Int16, _) | (_, Int16) | (Int8, UInt8) | (UInt8, Int8) => Some(Int16),
        (Int8, _) | (_, Int8) => Some(Int8),
        (UInt8, _) | (_, UInt8) => Some(UInt8),
        _ => None,
    }
}

fn create_decimal32_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal32(
        DECIMAL32_MAX_PRECISION.min(precision),
        DECIMAL32_MAX_SCALE.min(scale),
    )
}

fn create_decimal64_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal64(
        DECIMAL64_MAX_PRECISION.min(precision),
        DECIMAL64_MAX_SCALE.min(scale),
    )
}

fn create_decimal128_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal128(
        DECIMAL128_MAX_PRECISION.min(precision),
        DECIMAL128_MAX_SCALE.min(scale),
    )
}

fn create_decimal256_type(precision: u8, scale: i8) -> DataType {
    DataType::Decimal256(
        DECIMAL256_MAX_PRECISION.min(precision),
        DECIMAL256_MAX_SCALE.min(scale),
    )
}

/// Determine if at least of one of lhs and rhs is numeric, and the other must be NULL or numeric
fn both_numeric_or_null_and_numeric(lhs_type: &DataType, rhs_type: &DataType) -> bool {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (_, Null) => lhs_type.is_numeric(),
        (Null, _) => rhs_type.is_numeric(),
        (Dictionary(_, lhs_value_type), Dictionary(_, rhs_value_type)) => {
            lhs_value_type.is_numeric() && rhs_value_type.is_numeric()
        }
        (Dictionary(_, value_type), _) => value_type.is_numeric() && rhs_type.is_numeric(),
        (_, Dictionary(_, value_type)) => lhs_type.is_numeric() && value_type.is_numeric(),
        (RunEndEncoded(_, lhs_field), RunEndEncoded(_, rhs_field)) => {
            lhs_field.data_type().is_numeric() && rhs_field.data_type().is_numeric()
        }
        (RunEndEncoded(_, field), _) => field.data_type().is_numeric() && rhs_type.is_numeric(),
        (_, RunEndEncoded(_, field)) => lhs_type.is_numeric() && field.data_type().is_numeric(),
        _ => lhs_type.is_numeric() && rhs_type.is_numeric(),
    }
}

/// Coerce two Dictionary types by coercing their value types using
/// `coerce_fn` (either [`comparison_coercion`] or [`type_union_coercion`]).
///
/// If `preserve_dictionaries` is true, dictionaries will be preserved
/// when possible.
fn dictionary_coercion<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    preserve_dictionaries: bool,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (
            Dictionary(_lhs_index_type, lhs_value_type),
            Dictionary(_rhs_index_type, rhs_value_type),
        ) => coerce_fn(lhs_value_type, rhs_value_type),
        (d @ Dictionary(_, value_type), other_type)
        | (other_type, d @ Dictionary(_, value_type))
            if preserve_dictionaries && value_type.as_ref() == other_type =>
        {
            Some(d.clone())
        }
        (Dictionary(_index_type, value_type), _) => coerce_fn(value_type, rhs_type),
        (_, Dictionary(_index_type, value_type)) => coerce_fn(lhs_type, value_type),
        _ => None,
    }
}

/// Coerce two RunEndEncoded types using `coerce_fn`
/// (either [`comparison_coercion`] or [`type_union_coercion`]).
///
/// If `preserve_ree` is true, REE will be preserved when possible.
fn ree_coercion<F>(
    lhs_type: &DataType,
    rhs_type: &DataType,
    preserve_ree: bool,
    coerce_fn: F,
) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (RunEndEncoded(_, lhs_values_field), RunEndEncoded(_, rhs_values_field)) => {
            coerce_fn(lhs_values_field.data_type(), rhs_values_field.data_type())
        }
        (ree @ RunEndEncoded(_, values_field), other_type)
        | (other_type, ree @ RunEndEncoded(_, values_field))
            if preserve_ree
                && values_field.data_type() == other_type
                && !crate::metadata::data_type_contains_time(other_type) =>
        {
            Some(ree.clone())
        }
        (RunEndEncoded(_, values_field), _) => coerce_fn(values_field.data_type(), rhs_type),
        (_, RunEndEncoded(_, values_field)) => coerce_fn(lhs_type, values_field.data_type()),
        _ => None,
    }
}

/// Coercion rules for string concat.
/// This is a union of string coercion rules and specified rules:
/// 1. At least one side of lhs and rhs should be string type (Utf8 / LargeUtf8)
/// 2. Data type of the other side should be able to cast to string type
/// 3. Binary and string types cannot be mixed
fn string_concat_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<Signature> {
    use arrow::datatypes::DataType::*;

    string_coercion(lhs_type, rhs_type)
        .map(Signature::uniform)
        .or_else(|| match (lhs_type, rhs_type) {
            // Allow concatenation of mixed fixed size binary
            (FixedSizeBinary(l), FixedSizeBinary(r)) => Some(Signature {
                lhs: lhs_type.clone(),
                rhs: rhs_type.clone(),
                ret: FixedSizeBinary(l + r),
            }),
            // Allow pure binary + binary
            (
                Binary | LargeBinary | BinaryView | FixedSizeBinary(_),
                Binary | LargeBinary | BinaryView | FixedSizeBinary(_),
            ) => {
                // Coerce fixed-sized binary to variable-sized `Binary` to make uniform signature
                // with the `Binary` result
                let lhs_type = match lhs_type {
                    FixedSizeBinary(_) => &Binary,
                    val => val,
                };
                let rhs_type = match rhs_type {
                    FixedSizeBinary(_) => &Binary,
                    val => val,
                };
                binary_coercion(lhs_type, rhs_type).map(Signature::uniform)
            }
            // Predicate-based coercion rules are following,
            // including mixed binary + string combinations
            (Utf8View, from_type) | (from_type, Utf8View) => {
                string_concat_internal_coercion(from_type, &Utf8View).map(Signature::uniform)
            }
            (Utf8, from_type) | (from_type, Utf8) => {
                string_concat_internal_coercion(from_type, &Utf8).map(Signature::uniform)
            }
            (LargeUtf8, from_type) | (from_type, LargeUtf8) => {
                string_concat_internal_coercion(from_type, &LargeUtf8).map(Signature::uniform)
            }
            (Dictionary(_, lhs_value_type), Dictionary(_, rhs_value_type)) => {
                string_coercion(lhs_value_type, rhs_value_type)
                    .or(None)
                    .map(Signature::uniform)
            }
            _ => None,
        })
}

fn array_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    if lhs_type.equals_datatype(rhs_type)
        && crate::data_type::data_types_have_aligned_struct_names(lhs_type, rhs_type)
    {
        Some(lhs_type.to_owned())
    } else {
        None
    }
}

/// If `from_type` can be casted to `to_type`, return `to_type`, otherwise
/// return `None`.
fn string_concat_internal_coercion(from_type: &DataType, to_type: &DataType) -> Option<DataType> {
    if can_cast_types(from_type, to_type) {
        Some(to_type.to_owned())
    } else {
        None
    }
}

/// Coercion rules for string view types (Utf8/LargeUtf8/Utf8View):
/// If at least one argument is a string view, we coerce to string view
/// based on the observation that StringArray to StringViewArray is cheap but not vice versa.
///
/// Between Utf8 and LargeUtf8, we coerce to LargeUtf8.
pub fn string_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        // If Utf8View is in any side, we coerce to Utf8View.
        (Utf8View, Utf8View | Utf8 | LargeUtf8) | (Utf8 | LargeUtf8, Utf8View) => Some(Utf8View),
        // Then, if LargeUtf8 is in any side, we coerce to LargeUtf8.
        (LargeUtf8, Utf8 | LargeUtf8) | (Utf8, LargeUtf8) => Some(LargeUtf8),
        // Utf8 coerces to Utf8
        (Utf8, Utf8) => Some(Utf8),
        _ => None,
    }
}

/// Coerce two list element fields to a common type using the provided
/// coercion function for element types.
fn coerce_list_children<F>(
    lhs_field: &FieldRef,
    rhs_field: &FieldRef,
    coerce_fn: F,
) -> Option<FieldRef>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    let coerced_type = coerce_fn(lhs_field.data_type(), rhs_field.data_type())?;
    let is_nullable = lhs_field.is_nullable()
        || rhs_field.is_nullable()
        || cast_may_produce_null(lhs_field.data_type(), &coerced_type)
        || cast_may_produce_null(rhs_field.data_type(), &coerced_type);
    Some(Arc::new(
        (**lhs_field)
            .clone()
            .with_data_type(coerced_type)
            .with_nullable(is_nullable),
    ))
}

/// Coerce two list types by coercing their element types via `coerce_fn`
/// (either [`comparison_coercion`] or [`type_union_coercion`]).
fn list_coercion<F>(lhs_type: &DataType, rhs_type: &DataType, coerce_fn: F) -> Option<DataType>
where
    F: Fn(&DataType, &DataType) -> Option<DataType> + Copy,
{
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        // Coerce to the left side FixedSizeList type if the list lengths are the same,
        // otherwise coerce to list with the left type for dynamic length
        (FixedSizeList(lhs_field, ls), FixedSizeList(rhs_field, rs)) => {
            if ls == rs {
                Some(FixedSizeList(
                    coerce_list_children(lhs_field, rhs_field, coerce_fn)?,
                    *rs,
                ))
            } else {
                Some(List(coerce_list_children(lhs_field, rhs_field, coerce_fn)?))
            }
        }
        // LargeList on any side
        (
            LargeList(lhs_field),
            List(rhs_field) | LargeList(rhs_field) | FixedSizeList(rhs_field, _),
        )
        | (List(lhs_field) | FixedSizeList(lhs_field, _), LargeList(rhs_field)) => Some(LargeList(
            coerce_list_children(lhs_field, rhs_field, coerce_fn)?,
        )),
        // Lists on both sides
        (List(lhs_field), List(rhs_field) | FixedSizeList(rhs_field, _))
        | (FixedSizeList(lhs_field, _), List(rhs_field)) => {
            Some(List(coerce_list_children(lhs_field, rhs_field, coerce_fn)?))
        }
        // Sail: list views are coerced like lists, to LargeList if either side is large
        (
            LargeListView(lhs_field),
            List(rhs_field)
            | LargeList(rhs_field)
            | FixedSizeList(rhs_field, _)
            | ListView(rhs_field)
            | LargeListView(rhs_field),
        )
        | (
            List(lhs_field)
            | LargeList(lhs_field)
            | FixedSizeList(lhs_field, _)
            | ListView(lhs_field),
            LargeListView(rhs_field),
        )
        | (ListView(lhs_field), LargeList(rhs_field))
        | (LargeList(lhs_field), ListView(rhs_field)) => Some(LargeList(coerce_list_children(
            lhs_field, rhs_field, coerce_fn,
        )?)),
        // Sail: list views are coerced like lists, to List otherwise
        (
            ListView(lhs_field),
            List(rhs_field) | FixedSizeList(rhs_field, _) | ListView(rhs_field),
        )
        | (List(lhs_field) | FixedSizeList(lhs_field, _), ListView(rhs_field)) => {
            Some(List(coerce_list_children(lhs_field, rhs_field, coerce_fn)?))
        }
        _ => None,
    }
}

/// Coercion rules for binary (Binary/LargeBinary) to string (Utf8/LargeUtf8):
/// If one argument is binary and the other is a string then coerce to string
/// (e.g. for `like`)
pub fn binary_to_string_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (Binary, Utf8) => Some(Utf8),
        (Binary, LargeUtf8) => Some(LargeUtf8),
        (BinaryView, Utf8) => Some(Utf8View),
        (BinaryView, LargeUtf8) => Some(LargeUtf8),
        (LargeBinary, Utf8) => Some(LargeUtf8),
        (LargeBinary, LargeUtf8) => Some(LargeUtf8),
        (Utf8, Binary) => Some(Utf8),
        (Utf8, LargeBinary) => Some(LargeUtf8),
        (Utf8, BinaryView) => Some(Utf8View),
        (LargeUtf8, Binary) => Some(LargeUtf8),
        (LargeUtf8, LargeBinary) => Some(LargeUtf8),
        (LargeUtf8, BinaryView) => Some(LargeUtf8),
        _ => None,
    }
}

/// Coercion rules for binary types (Binary/LargeBinary/BinaryView): If at least one argument is
/// a binary type and both arguments can be coerced into a binary type, coerce
/// to binary type.
fn binary_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        // Prefer symmetric coercion (in case the function is called directly)
        (Binary, Binary) => Some(Binary),
        (LargeBinary, LargeBinary) => Some(LargeBinary),
        (BinaryView, BinaryView) => Some(BinaryView),
        // If BinaryView is in any side, we coerce to BinaryView.
        (BinaryView, Binary | LargeBinary | Utf8 | LargeUtf8 | Utf8View)
        | (LargeBinary | Binary | Utf8 | LargeUtf8 | Utf8View, BinaryView) => Some(BinaryView),
        // Prefer LargeBinary over Binary
        (Binary | Utf8 | LargeUtf8 | Utf8View, LargeBinary)
        | (LargeBinary, Binary | Utf8 | LargeUtf8 | Utf8View) => Some(LargeBinary),

        // If Utf8View/LargeUtf8 presents need to be large Binary
        (Utf8View | LargeUtf8, Binary) | (Binary, Utf8View | LargeUtf8) => Some(LargeBinary),
        (Binary, Utf8) | (Utf8, Binary) => Some(Binary),

        // Cast FixedSizeBinary to Binary
        (FixedSizeBinary(_), Binary) | (Binary, FixedSizeBinary(_)) => Some(Binary),
        (FixedSizeBinary(_), BinaryView) | (BinaryView, FixedSizeBinary(_)) => Some(BinaryView),

        _ => None,
    }
}

/// Coercion rules for like operations.
/// This is a union of string coercion rules, dictionary coercion rules, and REE coercion rules
/// Note: list_coercion is intentionally NOT included here because LIKE is a string pattern
/// matching operation and is not supported for nested types (List, Struct, etc.)
pub fn like_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    string_coercion(lhs_type, rhs_type)
        .or_else(|| binary_to_string_coercion(lhs_type, rhs_type))
        .or_else(|| dictionary_coercion(lhs_type, rhs_type, false, like_coercion))
        .or_else(|| ree_coercion(lhs_type, rhs_type, false, like_coercion))
        .or_else(|| regex_null_coercion(lhs_type, rhs_type))
        .or_else(|| null_coercion(lhs_type, rhs_type))
}

/// Coercion rules for regular expression comparison operations with NULL input.
fn regex_null_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    match (lhs_type, rhs_type) {
        (Null, Utf8View | Utf8 | LargeUtf8) => Some(rhs_type.clone()),
        (Utf8View | Utf8 | LargeUtf8, Null) => Some(lhs_type.clone()),
        (Null, Null) => Some(Utf8),
        _ => None,
    }
}

/// Coercion rules for regular expression comparison operations.
/// This is a union of string coercion rules, dictionary coercion rules, and REE coercion rules.
pub fn regex_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    string_coercion(lhs_type, rhs_type)
        .or_else(|| dictionary_coercion(lhs_type, rhs_type, false, regex_coercion))
        .or_else(|| ree_coercion(lhs_type, rhs_type, false, regex_coercion))
        .or_else(|| regex_null_coercion(lhs_type, rhs_type))
}

/// Checks if the TimeUnit associated with a Time32 or Time64 type is consistent,
/// as Time32 can only be used to Second and Millisecond accuracy, while Time64
/// is exclusively used to Microsecond and Nanosecond accuracy
fn is_time_with_valid_unit(datatype: &DataType) -> bool {
    matches!(
        datatype,
        &DataType::Time32(Second)
            | &DataType::Time32(Millisecond)
            | &DataType::Time64(Microsecond)
            | &DataType::Time64(Nanosecond)
    )
}

/// Non-strict Timezone Coercion is useful in scenarios where we can guarantee
/// a stable relationship between two timestamps of different timezones.
///
/// An example of this is binary comparisons (<, >, ==, etc). Arrow stores timestamps
/// as relative to UTC epoch, and then adds the timezone as an offset. As a result, we can always
/// do a binary comparison between the two times.
///
/// Timezone coercion is handled by the following rules:
/// - If only one has a timezone, coerce the other to match
/// - If both have a timezone, coerce to the left type
/// - "UTC" and "+00:00" are considered equivalent
fn temporal_coercion_nonstrict_timezone(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Timestamp(lhs_unit, lhs_tz), Timestamp(rhs_unit, rhs_tz)) => {
            let tz = match (lhs_tz, rhs_tz) {
                // If both have a timezone, use the left timezone.
                (Some(lhs_tz), Some(_rhs_tz)) => Some(Arc::clone(lhs_tz)),
                (Some(lhs_tz), None) => Some(Arc::clone(lhs_tz)),
                (None, Some(rhs_tz)) => Some(Arc::clone(rhs_tz)),
                (None, None) => None,
            };

            let unit = timeunit_coercion(lhs_unit, rhs_unit);

            Some(Timestamp(unit, tz))
        }
        _ => temporal_coercion(lhs_type, rhs_type),
    }
}

/// Strict Timezone coercion is useful in scenarios where we cannot guarantee a stable relationship
/// between two timestamps with different timezones or do not want implicit coercion between them.
///
/// An example of this when attempting to coerce function arguments. Functions already have a mechanism
/// for defining which timestamp types they want to support, so we do not want to do any further coercion.
///
/// Coercion rules for Temporal columns: the type that both lhs and rhs can be
/// casted to for the purpose of a date computation
/// For interval arithmetic, it doesn't handle datetime type +/- interval
/// Timezone coercion is handled by the following rules:
/// - If only one has a timezone, coerce the other to match
/// - If both have a timezone, throw an error
/// - "UTC" and "+00:00" are considered equivalent
fn temporal_coercion_strict_timezone(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;

    match (lhs_type, rhs_type) {
        (Timestamp(lhs_unit, lhs_tz), Timestamp(rhs_unit, rhs_tz)) => {
            let tz = match (lhs_tz, rhs_tz) {
                (Some(lhs_tz), Some(rhs_tz)) => {
                    match (lhs_tz.as_ref(), rhs_tz.as_ref()) {
                        // UTC and "+00:00" are the same by definition. Most other timezones
                        // do not have a 1-1 mapping between timezone and an offset from UTC
                        ("UTC", "+00:00") | ("+00:00", "UTC") => Some(Arc::clone(lhs_tz)),
                        (lhs, rhs) if lhs == rhs => Some(Arc::clone(lhs_tz)),
                        // can't cast across timezones
                        _ => {
                            return None;
                        }
                    }
                }
                (Some(lhs_tz), None) => Some(Arc::clone(lhs_tz)),
                (None, Some(rhs_tz)) => Some(Arc::clone(rhs_tz)),
                (None, None) => None,
            };

            let unit = timeunit_coercion(lhs_unit, rhs_unit);

            Some(Timestamp(unit, tz))
        }
        _ => temporal_coercion(lhs_type, rhs_type),
    }
}

fn temporal_math_coercion(
    lhs_type: &DataType,
    rhs_type: &DataType,
) -> Option<(DataType, DataType)> {
    use DataType::*;

    match (lhs_type, rhs_type) {
        // Coerce Date + int -> Date + Interval
        (Date32, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) => {
            Some((Date32, Interval(MonthDayNano)))
        }
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Date32) => {
            Some((Interval(MonthDayNano), Date32))
        }
        (Date64, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64) => {
            Some((Date64, Interval(MonthDayNano)))
        }
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Date64) => {
            Some((Interval(MonthDayNano), Date64))
        }
        // Coerce Date + time -> timestamp + Duration
        (Date32, Time32(_)) => Some((Timestamp(Nanosecond, None), Duration(Nanosecond))),
        (Time32(_), Date32) => Some((Duration(Nanosecond), Timestamp(Nanosecond, None))),

        (Date32, Time64(_)) => Some((Timestamp(Nanosecond, None), Duration(Nanosecond))),
        (Time64(_), Date32) => Some((Duration(Nanosecond), Timestamp(Nanosecond, None))),

        (Date64, Time32(_)) => Some((Timestamp(Nanosecond, None), Duration(Nanosecond))),
        (Time32(_), Date64) => Some((Duration(Nanosecond), Timestamp(Nanosecond, None))),

        (Date64, Time64(_)) => Some((Timestamp(Nanosecond, None), Duration(Nanosecond))),
        (Time64(_), Date64) => Some((Duration(Nanosecond), Timestamp(Nanosecond, None))),

        // Coerce Duration to match Timestamp's unit,
        // e.g. Timestamp(ms) + Duration(s) → Timestamp(ms) + Duration(ms)
        (Timestamp(ts_unit, tz), Duration(_)) => {
            Some((Timestamp(*ts_unit, tz.clone()), Duration(*ts_unit)))
        }
        (Duration(_), Timestamp(ts_unit, tz)) => {
            Some((Duration(*ts_unit), Timestamp(*ts_unit, tz.clone())))
        }
        // time - time -> Interval
        (Time32(_) | Time64(_), Time32(_) | Time64(_)) => {
            Some((Interval(MonthDayNano), Interval(MonthDayNano)))
        }
        // time + interval -> Interval
        (Time32(_) | Time64(_), Interval(_)) => {
            Some((Interval(MonthDayNano), Interval(MonthDayNano)))
        }
        (Interval(_), Time32(_) | Time64(_)) => {
            Some((Interval(MonthDayNano), Interval(MonthDayNano)))
        }
        // Interval * number => Interval
        (
            Interval(_),
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float16 | Float32
            | Float64,
        ) => Some((Interval(MonthDayNano), Interval(MonthDayNano))),
        (
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float16 | Float32
            | Float64,
            Interval(_),
        ) => Some((Interval(MonthDayNano), Interval(MonthDayNano))),
        _ => None,
    }
}

fn time_type_for_unit(unit: TimeUnit) -> DataType {
    match unit {
        TimeUnit::Second | TimeUnit::Millisecond => DataType::Time32(unit),
        TimeUnit::Microsecond | TimeUnit::Nanosecond => DataType::Time64(unit),
    }
}

pub fn time_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::{Time32, Time64};

    match (lhs_type, rhs_type) {
        (Time32(lhs_unit) | Time64(lhs_unit), Time32(rhs_unit) | Time64(rhs_unit))
            if is_time_with_valid_unit(lhs_type) && is_time_with_valid_unit(rhs_type) =>
        {
            Some(time_type_for_unit(timeunit_coercion(lhs_unit, rhs_unit)))
        }
        _ => None,
    }
}

fn temporal_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    use arrow::datatypes::DataType::*;
    use arrow::datatypes::IntervalUnit::*;
    use arrow::datatypes::TimeUnit::*;

    match (lhs_type, rhs_type) {
        (Interval(_) | Duration(_), Interval(_) | Duration(_)) => Some(Interval(MonthDayNano)),
        (Date32, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64)
        | (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Date32) => Some(Date32),
        (Date64, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64)
        | (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Date64) => Some(Date64),
        (Date64, Date32) | (Date32, Date64) => Some(Date64),
        (Time32(_) | Time64(_), Time32(_) | Time64(_)) => time_coercion(lhs_type, rhs_type),
        (Date32, Time32(_)) | (Time32(_), Date32) => Some(Timestamp(Nanosecond, None)),
        (Date32, Time64(_)) | (Time64(_), Date32) => Some(Timestamp(Nanosecond, None)),
        (Date64, Time32(_)) | (Time32(_), Date64) => Some(Timestamp(Nanosecond, None)),
        (Date64, Time64(_)) | (Time64(_), Date64) => Some(Timestamp(Nanosecond, None)),
        (Timestamp(_, None), Date64) | (Date64, Timestamp(_, None)) => {
            Some(Timestamp(Nanosecond, None))
        }
        (Timestamp(_, _tz), Date64) | (Date64, Timestamp(_, _tz)) => {
            Some(Timestamp(Nanosecond, None))
        }
        (Timestamp(_, None), Date32) | (Date32, Timestamp(_, None)) => {
            Some(Timestamp(Nanosecond, None))
        }
        (Timestamp(_, _tz), Date32) | (Date32, Timestamp(_, _tz)) => {
            Some(Timestamp(Nanosecond, None))
        }
        _ => None,
    }
}

fn timeunit_coercion(lhs_unit: &TimeUnit, rhs_unit: &TimeUnit) -> TimeUnit {
    use arrow::datatypes::TimeUnit::*;
    match (lhs_unit, rhs_unit) {
        (Second, Second) => Second,
        (Nanosecond, _) | (_, Nanosecond) => Nanosecond,
        (Microsecond, _) | (_, Microsecond) => Microsecond,
        (Millisecond, _) | (_, Millisecond) => Millisecond,
    }
}

/// Coercion rules from NULL type. Since NULL can be cast to any other type in arrow,
/// either lhs or rhs is NULL, if NULL can be cast to type of the other side, the coercion is valid.
fn null_coercion(lhs_type: &DataType, rhs_type: &DataType) -> Option<DataType> {
    match (lhs_type, rhs_type) {
        (DataType::Null, other_type) | (other_type, DataType::Null) => {
            if crate::metadata::data_type_contains_ree_time(other_type) {
                let unwrapped = crate::metadata::unwrap_time_encodings(other_type);
                return can_cast_types(&DataType::Null, &unwrapped).then_some(unwrapped);
            }
            if can_cast_types(&DataType::Null, other_type) {
                Some(other_type.clone())
            } else {
                None
            }
        }
        _ => None,
    }
}
