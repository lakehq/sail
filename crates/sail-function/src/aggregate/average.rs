// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/functions-aggregate/src/average.rs

//! Defines `Avg` & `Mean` aggregate & accumulators

use std::fmt::Debug;
use std::marker::PhantomData;
use std::mem::{size_of, size_of_val};
use std::sync::{Arc, LazyLock};

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowNumericType, ArrowPrimitiveType, AsArray,
    BooleanArray, PrimitiveArray, PrimitiveBuilder, UInt64Array,
};
use arrow::buffer::NullBuffer;
use arrow::compute::{DecimalCast, sum};
use arrow::datatypes::{
    ArrowNativeType, DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL64_MAX_SCALE,
    DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE,
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType,
    DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType,
    Field, FieldRef, Float64Type, TimeUnit, UInt64Type,
};
use datafusion_common::types::{NativeType, logical_float64};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_datafusion_err, internal_err,
    not_impl_err,
};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Coercion, EmitTo, GroupSelection,
    GroupsAccumulator, ReversedUDAF, Signature, TypeSignature, TypeSignatureClass, Volatility,
};
use datafusion_functions_aggregate_common::aggregate::avg_distinct::Float64DistinctAvgAccumulator;
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::accumulate::NullState;
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::nulls::{
    filtered_null_mask, set_nulls,
};
use datafusion_functions_aggregate_common::utils::GenericDistinctBuffer;
use log::debug;

pub fn avg_udaf() -> Arc<AggregateUDF> {
    static INSTANCE: LazyLock<Arc<AggregateUDF>> =
        LazyLock::new(|| Arc::new(AggregateUDF::from(Avg::new())));
    Arc::clone(&INSTANCE)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Avg {
    signature: Signature,
    aliases: Vec<String>,
}

impl Avg {
    pub fn new() -> Self {
        Self {
            // Supported types smallint, int, bigint, real, double precision, decimal, or interval
            // Refer to https://www.postgresql.org/docs/8.2/functions-aggregate.html doc
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![Coercion::new_exact(
                        TypeSignatureClass::Decimal,
                    )]),
                    TypeSignature::Coercible(vec![Coercion::new_exact(
                        TypeSignatureClass::Duration,
                    )]),
                    TypeSignature::Coercible(vec![Coercion::new_implicit(
                        TypeSignatureClass::Native(logical_float64()),
                        vec![TypeSignatureClass::Integer, TypeSignatureClass::Float],
                        NativeType::Float64,
                    )]),
                ],
                Volatility::Immutable,
            ),
            aliases: vec![String::from("mean")],
        }
    }
}

impl Default for Avg {
    fn default() -> Self {
        Self::new()
    }
}

/// Digits reserved above the input precision for `avg`'s intermediate sum: 4 for
/// the scale-up [`DecimalAverager`] applies before dividing (`Avg::return_field`
/// adds 4 to the scale), 9 for the row count.
///
/// The 9 is a row budget. A sum of `n` rows of `Decimal(p, _)` is bounded by
/// `n * 10^p`, so a sum type with `p + 4 + 9` digits holds `10^9` rows. The sum
/// wraps on overflow, like the `sum` aggregate; the budget is what puts that out
/// of reach. `Decimal256` input near max precision is the exception: no wider
/// type exists, so its sum keeps only whatever headroom `Decimal256(76, _)` has
/// left, as before this budget was introduced.
const AVG_SUM_HEADROOM_DIGITS: u8 = 13;

/// The narrowest decimal that can accumulate `avg`'s sum over `data_type`, never
/// narrower than `data_type` itself. Other types accumulate as themselves.
fn avg_sum_data_type(data_type: &DataType) -> DataType {
    let (precision, scale, input_max_precision) = match data_type {
        DataType::Decimal32(precision, scale) => (*precision, *scale, DECIMAL32_MAX_PRECISION),
        DataType::Decimal64(precision, scale) => (*precision, *scale, DECIMAL64_MAX_PRECISION),
        DataType::Decimal128(precision, scale) => (*precision, *scale, DECIMAL128_MAX_PRECISION),
        DataType::Decimal256(precision, scale) => (*precision, *scale, DECIMAL256_MAX_PRECISION),
        data_type => return data_type.clone(),
    };

    let required = precision
        .saturating_add(AVG_SUM_HEADROOM_DIGITS)
        .max(input_max_precision);

    // `required` always exceeds `DECIMAL32_MAX_PRECISION`, so a `Decimal32` sum is
    // never wide enough, not even for `Decimal32` input
    if required <= DECIMAL64_MAX_PRECISION {
        DataType::Decimal64(DECIMAL64_MAX_PRECISION, scale)
    } else if required <= DECIMAL128_MAX_PRECISION {
        DataType::Decimal128(DECIMAL128_MAX_PRECISION, scale)
    } else {
        DataType::Decimal256(DECIMAL256_MAX_PRECISION, scale)
    }
}

/// Instantiates `$builder::<Input, Sum, Output>` for every combination
/// [`avg_sum_data_type`] and [`avg_decimal_return_type`] can produce.
macro_rules! decimal_avg_dispatch {
    ($input:expr, $sum:expr, $output:expr, $builder:ident) => {{
        let input = $input;
        let sum = $sum;
        let output = $output;
        match (input, sum, output) {
            (DataType::Decimal32(..), DataType::Decimal64(..), DataType::Decimal32(..)) => {
                $builder::<Decimal32Type, Decimal64Type, Decimal32Type>(sum, output)
            }
            (DataType::Decimal32(..), DataType::Decimal128(..), DataType::Decimal64(..)) => {
                $builder::<Decimal32Type, Decimal128Type, Decimal64Type>(sum, output)
            }
            (DataType::Decimal64(..), DataType::Decimal64(..), DataType::Decimal64(..)) => {
                $builder::<Decimal64Type, Decimal64Type, Decimal64Type>(sum, output)
            }
            (DataType::Decimal64(..), DataType::Decimal128(..), DataType::Decimal64(..)) => {
                $builder::<Decimal64Type, Decimal128Type, Decimal64Type>(sum, output)
            }
            (DataType::Decimal64(..), DataType::Decimal128(..), DataType::Decimal128(..)) => {
                $builder::<Decimal64Type, Decimal128Type, Decimal128Type>(sum, output)
            }
            (DataType::Decimal128(..), DataType::Decimal128(..), DataType::Decimal128(..)) => {
                $builder::<Decimal128Type, Decimal128Type, Decimal128Type>(sum, output)
            }
            (DataType::Decimal128(..), DataType::Decimal256(..), DataType::Decimal128(..)) => {
                $builder::<Decimal128Type, Decimal256Type, Decimal128Type>(sum, output)
            }
            (DataType::Decimal256(..), DataType::Decimal256(..), DataType::Decimal256(..)) => {
                $builder::<Decimal256Type, Decimal256Type, Decimal256Type>(sum, output)
            }
            (input, sum, output) => {
                internal_err!("avg cannot accumulate {input} as {sum} and return {output}")
            }
        }
    }};
}

/// Returns `Decimal(precision + 4, scale + 4)`, widening `Decimal32` and
/// `Decimal64` when necessary and never narrowing. `Decimal128` is bounded at
/// `(DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE)` to match
/// [Spark's average type derivation] (`DecimalType.bounded(p + 4, s + 4)`)
/// without widening to `Decimal256`. `Decimal256` is bounded at
/// `(DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE)`.
///
/// [Spark's average type derivation]: https://github.com/apache/spark/blob/fcf636d9eb8d645c24be3db2d599aba2d7e2955a/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Average.scala#L66
fn avg_decimal_return_type(data_type: &DataType) -> Result<DataType> {
    match data_type {
        DataType::Decimal32(precision, scale) => {
            let precision = precision.saturating_add(4);
            let scale = scale.saturating_add(4);
            if precision <= DECIMAL32_MAX_PRECISION {
                Ok(DataType::Decimal32(precision, scale))
            } else {
                Ok(DataType::Decimal64(
                    DECIMAL64_MAX_PRECISION.min(precision),
                    DECIMAL64_MAX_SCALE.min(scale),
                ))
            }
        }
        DataType::Decimal64(precision, scale) => {
            let precision = precision.saturating_add(4);
            let scale = scale.saturating_add(4);
            if precision <= DECIMAL64_MAX_PRECISION {
                Ok(DataType::Decimal64(precision, scale))
            } else {
                Ok(DataType::Decimal128(
                    DECIMAL128_MAX_PRECISION.min(precision),
                    DECIMAL128_MAX_SCALE.min(scale),
                ))
            }
        }
        DataType::Decimal128(precision, scale) => {
            let precision = DECIMAL128_MAX_PRECISION.min(precision.saturating_add(4));
            let scale = DECIMAL128_MAX_SCALE.min(scale.saturating_add(4));
            Ok(DataType::Decimal128(precision, scale))
        }
        DataType::Decimal256(precision, scale) => {
            let precision = DECIMAL256_MAX_PRECISION.min(precision.saturating_add(4));
            let scale = DECIMAL256_MAX_SCALE.min(scale.saturating_add(4));
            Ok(DataType::Decimal256(precision, scale))
        }
        _ => internal_err!("expected a decimal type, got {data_type}"),
    }
}

impl AggregateUDFImpl for Avg {
    fn name(&self) -> &str {
        "avg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let [arg] = arg_fields else {
            return exec_err!("avg expects 1 argument, got {}", arg_fields.len());
        };
        let data_type = match arg.data_type() {
            data_type @ (DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)) => avg_decimal_return_type(data_type)?,
            DataType::Duration(time_unit) => DataType::Duration(*time_unit),
            _ => DataType::Float64,
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let data_type = acc_args.expr_fields[0].data_type();
        use DataType::*;

        // instantiate specialized accumulator based for the type
        if acc_args.is_distinct {
            match (data_type, acc_args.return_type()) {
                // Numeric types are converted to Float64 via `coerce_avg_type` during logical plan creation
                (Float64, _) => Ok(Box::new(Float64DistinctAvgAccumulator::default())),

                (
                    Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                    Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                ) => {
                    let sum_data_type = avg_sum_data_type(data_type);
                    decimal_avg_dispatch!(
                        data_type,
                        &sum_data_type,
                        acc_args.return_type(),
                        decimal_distinct_avg_accumulator
                    )
                }

                (dt, return_type) => exec_err!(
                    "AVG(DISTINCT) for ({} --> {}) not supported",
                    dt,
                    return_type
                ),
            }
        } else {
            match (&data_type, acc_args.return_type()) {
                (Float64, Float64) => Ok(Box::<AvgAccumulator>::default()),
                (
                    Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                    Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                ) => {
                    let sum_data_type = avg_sum_data_type(data_type);
                    decimal_avg_dispatch!(
                        data_type,
                        &sum_data_type,
                        acc_args.return_type(),
                        decimal_avg_accumulator
                    )
                }

                (Duration(time_unit), Duration(result_unit)) => {
                    Ok(Box::new(DurationAvgAccumulator {
                        sum: None,
                        count: 0,
                        time_unit: *time_unit,
                        result_unit: *result_unit,
                    }))
                }

                (dt, return_type) => {
                    exec_err!("AvgAccumulator for ({} --> {})", dt, return_type)
                }
            }
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct {
            // Decimal accumulator actually uses a different precision during accumulation,
            // see DecimalDistinctAvgAccumulator::with_decimal_params
            let dt = match args.input_fields[0].data_type() {
                DataType::Decimal32(_, scale) => {
                    DataType::Decimal32(DECIMAL32_MAX_PRECISION, *scale)
                }
                DataType::Decimal64(_, scale) => {
                    DataType::Decimal64(DECIMAL64_MAX_PRECISION, *scale)
                }
                DataType::Decimal128(_, scale) => {
                    DataType::Decimal128(DECIMAL128_MAX_PRECISION, *scale)
                }
                DataType::Decimal256(_, scale) => {
                    DataType::Decimal256(DECIMAL256_MAX_PRECISION, *scale)
                }
                _ => args.return_type().clone(),
            };
            // Similar to datafusion_functions_aggregate::sum::Sum::state_fields
            // since the accumulator uses DistinctSumAccumulator internally.
            Ok(vec![
                Field::new_list(
                    format_state_name(args.name, "avg distinct"),
                    Field::new_list_field(dt, true),
                    false,
                )
                .into(),
            ])
        } else {
            let sum_data_type = avg_sum_data_type(args.input_fields[0].data_type());
            Ok(vec![
                Field::new(
                    format_state_name(args.name, "count"),
                    DataType::UInt64,
                    true,
                ),
                Field::new(format_state_name(args.name, "sum"), sum_data_type, true),
            ]
            .into_iter()
            .map(Arc::new)
            .collect())
        }
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        matches!(
            args.return_field.data_type(),
            DataType::Float64
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Duration(_)
        ) && !args.is_distinct
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        use DataType::*;

        let data_type = args.expr_fields[0].data_type();

        // instantiate specialized accumulator based for the type
        match (data_type, args.return_field.data_type()) {
            (Float64, Float64) => Ok(Box::new(AvgGroupsAccumulator::<Float64Type, _>::new(
                data_type,
                args.return_field.data_type(),
                |sum: f64, count: u64| Ok(sum / count as f64),
            ))),
            (
                Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
            ) => {
                let sum_data_type = avg_sum_data_type(data_type);
                decimal_avg_dispatch!(
                    data_type,
                    &sum_data_type,
                    args.return_field.data_type(),
                    decimal_avg_groups_accumulator
                )
            }

            (Duration(time_unit), Duration(_result_unit)) => {
                let avg_fn = move |sum: i64, count: u64| Ok(sum / count as i64);

                match time_unit {
                    TimeUnit::Second => Ok(Box::new(
                        AvgGroupsAccumulator::<DurationSecondType, _>::new(
                            data_type,
                            args.return_type(),
                            avg_fn,
                        ),
                    )),
                    TimeUnit::Millisecond => Ok(Box::new(AvgGroupsAccumulator::<
                        DurationMillisecondType,
                        _,
                    >::new(
                        data_type, args.return_type(), avg_fn
                    ))),
                    TimeUnit::Microsecond => Ok(Box::new(AvgGroupsAccumulator::<
                        DurationMicrosecondType,
                        _,
                    >::new(
                        data_type, args.return_type(), avg_fn
                    ))),
                    TimeUnit::Nanosecond => Ok(Box::new(AvgGroupsAccumulator::<
                        DurationNanosecondType,
                        _,
                    >::new(
                        data_type, args.return_type(), avg_fn
                    ))),
                }
            }

            _ => not_impl_err!(
                "AvgGroupsAccumulator for ({} --> {})",
                &data_type,
                args.return_field.data_type()
            ),
        }
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }
}

/// The precision and scale of a decimal `DataType`
fn decimal_parts(data_type: &DataType) -> Result<(u8, i8)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Ok((*precision, *scale)),
        data_type => internal_err!("expected a decimal type, got {data_type}"),
    }
}

// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/functions-aggregate-common/src/utils.rs#L78-L164
/// Computes averages for decimal values using Spark-compatible `HALF_UP`
/// rounding, checking for overflow against the target precision.
struct DecimalAverager<T: DecimalType> {
    /// Scale multiplier `10^(target_scale - sum_scale)`.
    scale_factor: T::Native,
    /// Output precision.
    target_precision: u8,
    /// Output scale.
    target_scale: i8,
}

impl<T: DecimalType> DecimalAverager<T> {
    fn try_new(sum_scale: i8, target_precision: u8, target_scale: i8) -> Result<Self> {
        let scale_diff = i32::from(target_scale) - i32::from(sum_scale);
        let Ok(scale_exp) = u32::try_from(scale_diff) else {
            return exec_err!("Arithmetic Overflow in AvgAccumulator");
        };
        let ten = T::Native::from_usize(10_usize).ok_or_else(|| {
            internal_datafusion_err!("Failed to compute scale_factor in DecimalAverager")
        })?;
        let scale_factor = ten
            .pow_checked(scale_exp)
            .map_err(|_| exec_datafusion_err!("Arithmetic Overflow in AvgAccumulator"))?;
        Ok(Self {
            scale_factor,
            target_precision,
            target_scale,
        })
    }

    #[inline(always)]
    fn avg(&self, sum: T::Native, count: T::Native) -> Result<T::Native> {
        let zero = T::Native::ZERO;
        if count.is_le(zero) {
            return internal_err!("Invalid count in DecimalAverager: {count:?}");
        }
        let value = sum
            .mul_checked(self.scale_factor)
            .map_err(|_| exec_datafusion_err!("Arithmetic Overflow in AvgAccumulator"))?;
        let (quot, rem) = value.div_rem_wrapping(count);
        let abs_rem = if rem.is_lt(zero) {
            zero.sub_wrapping(rem)
        } else {
            rem
        };
        // Overflow-safe `HALF_UP`: `2 * |rem| >= count` iff `|rem| >= count - |rem|`.
        // Check `rem > 0` (not `quot >= 0`) so `-1 / 2` (`quot == 0, rem == -1`)
        // rounds away from zero to `-1`.
        let rounded = if abs_rem.is_ge(count.sub_wrapping(abs_rem)) {
            if rem.is_gt(zero) {
                quot.add_checked(T::Native::ONE)
            } else {
                quot.sub_checked(T::Native::ONE)
            }
        } else {
            Ok(quot)
        }
        .map_err(|_| exec_datafusion_err!("Arithmetic Overflow in AvgAccumulator"))?;

        T::validate_decimal_precision(rounded, self.target_precision, self.target_scale)
            .map_err(|_| exec_datafusion_err!("Arithmetic Overflow in AvgAccumulator"))?;
        Ok(rounded)
    }
}

// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/functions-aggregate-common/src/aggregate/avg_distinct/decimal.rs#L19-L140
/// Generic implementation of `AVG DISTINCT` for Decimal types using
/// [`DecimalAverager`] (`HALF_UP` rounding).
#[derive(Debug)]
struct DecimalDistinctAvgAccumulator<
    I: DecimalType + Debug,
    S: DecimalType + Debug = I,
    O: DecimalType + Debug = I,
> {
    values: GenericDistinctBuffer<I>,
    sum_scale: i8,
    target_precision: u8,
    target_scale: i8,
    _types: PhantomData<(S, O)>,
}

impl<I, S, O> DecimalDistinctAvgAccumulator<I, S, O>
where
    I: DecimalType + Debug,
    S: DecimalType + Debug,
    O: DecimalType + Debug,
{
    fn with_decimal_params(sum_scale: i8, target_precision: u8, target_scale: i8) -> Self {
        let data_type = I::TYPE_CONSTRUCTOR(I::MAX_PRECISION, sum_scale);

        Self {
            values: GenericDistinctBuffer::new(data_type),
            sum_scale,
            target_precision,
            target_scale,
            _types: PhantomData,
        }
    }
}

impl<I, S, O> Accumulator for DecimalDistinctAvgAccumulator<I, S, O>
where
    I: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native> + DecimalCast,
    S::Native: DecimalCast,
    O::Native: DecimalCast,
{
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.values.state()
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.values.update_batch(values)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.values.merge_batch(states)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let out_type = O::TYPE_CONSTRUCTOR(self.target_precision, self.target_scale);
        let count = self.values.values.len();
        if count == 0 {
            return ScalarValue::new_primitive::<O>(None, &out_type);
        }

        // Sum the distinct input values in the wider `S` so the total cannot
        // overflow the input's native width (mirrors the non-distinct path).
        let mut sum = S::Native::usize_as(0);
        for value in &self.values.values {
            sum = add_avg_sum::<I, S>(sum, value.0);
        }

        let Some(count) = S::Native::from_usize(count) else {
            return exec_err!(
                "Arithmetic overflow in avg: the distinct count {count} cannot \
                 be represented in the sum type"
            );
        };

        let averager = DecimalAverager::<S>::try_new(
            self.sum_scale,
            self.target_precision,
            self.target_scale,
        )?;
        // Converting the average to the output type cannot fail in practice:
        // `DecimalAverager::avg` validates it against the output precision,
        // whose bound fits the output's native type by construction.
        let avg = O::Native::from_decimal(averager.avg(sum, count)?).ok_or_else(|| {
            exec_datafusion_err!(
                "Arithmetic overflow in avg: the computed average does not fit \
                 the output type"
            )
        })?;
        ScalarValue::new_primitive::<O>(Some(avg), &out_type)
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.size()
    }
}

fn decimal_avg_fn<O, S>(
    sum_scale: i8,
    target_precision: u8,
    target_scale: i8,
) -> Result<impl Fn(S::Native, u64) -> Result<O::Native> + Send + Sync + 'static>
where
    O: DecimalType,
    S: DecimalType,
    O::Native: DecimalCast,
    S::Native: DecimalCast,
{
    let decimal_averager =
        DecimalAverager::<S>::try_new(sum_scale, target_precision, target_scale)?;

    Ok(move |sum, count: u64| {
        let Some(count) = usize::try_from(count).ok().and_then(S::Native::from_usize) else {
            return exec_err!(
                "Arithmetic overflow in avg: the row count {count} cannot be \
                 represented in the sum type"
            );
        };

        // Converting the average to the output type cannot fail in practice:
        // `DecimalAverager::avg` validates it against the output precision,
        // whose bound fits the output's native type by construction.
        O::Native::from_decimal(decimal_averager.avg(sum, count)?).ok_or_else(|| {
            exec_datafusion_err!(
                "Arithmetic overflow in avg: the computed average does not fit \
                 the output type"
            )
        })
    })
}

fn decimal_avg_accumulator<I, S, O>(
    sum_data_type: &DataType,
    return_data_type: &DataType,
) -> Result<Box<dyn Accumulator>>
where
    I: DecimalType + ArrowNumericType + Debug + Send + Sync,
    O: DecimalType + ArrowNumericType + Debug + Send + Sync,
    S: DecimalType + ArrowNumericType + Debug + Send + Sync,
    I::Native: Into<S::Native> + DecimalCast,
    O::Native: DecimalCast,
    S::Native: DecimalCast,
{
    let (_, sum_scale) = decimal_parts(sum_data_type)?;
    let (target_precision, target_scale) = decimal_parts(return_data_type)?;
    let avg_fn = decimal_avg_fn::<O, S>(sum_scale, target_precision, target_scale)?;

    Ok(Box::new(DecimalAvgAccumulator::<I, S, _, O>::new(
        sum_data_type.clone(),
        return_data_type.clone(),
        avg_fn,
    )))
}

fn decimal_distinct_avg_accumulator<I, S, O>(
    sum_data_type: &DataType,
    return_data_type: &DataType,
) -> Result<Box<dyn Accumulator>>
where
    I: DecimalType + ArrowNumericType + Debug + Send + Sync,
    O: DecimalType + ArrowNumericType + Debug + Send + Sync,
    S: DecimalType + ArrowNumericType + Debug + Send + Sync,
    I::Native: Into<S::Native> + DecimalCast,
    O::Native: DecimalCast,
    S::Native: DecimalCast,
{
    let (_, sum_scale) = decimal_parts(sum_data_type)?;
    let (target_precision, target_scale) = decimal_parts(return_data_type)?;

    Ok(Box::new(
        DecimalDistinctAvgAccumulator::<I, S, O>::with_decimal_params(
            sum_scale,
            target_precision,
            target_scale,
        ),
    ))
}

fn decimal_avg_groups_accumulator<I, S, O>(
    sum_data_type: &DataType,
    return_data_type: &DataType,
) -> Result<Box<dyn GroupsAccumulator>>
where
    I: DecimalType + ArrowNumericType + Debug + Send + Sync,
    O: DecimalType + ArrowNumericType + Debug + Send + Sync,
    S: DecimalType + ArrowNumericType + Debug + Send + Sync,
    I::Native: Into<S::Native> + DecimalCast,
    O::Native: DecimalCast,
    S::Native: DecimalCast,
{
    let (_, sum_scale) = decimal_parts(sum_data_type)?;
    let (target_precision, target_scale) = decimal_parts(return_data_type)?;
    let avg_fn = decimal_avg_fn::<O, S>(sum_scale, target_precision, target_scale)?;

    Ok(Box::new(AvgGroupsAccumulator::<I, _, S, O>::new(
        sum_data_type,
        return_data_type,
        avg_fn,
    )))
}

/// An accumulator to compute the average
#[derive(Debug, Default)]
pub struct AvgAccumulator {
    sum: Option<f64>,
    count: u64,
}

impl Accumulator for AvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<Float64Type>();
        self.count += (values.len() - values.null_count()) as u64;
        if let Some(x) = sum(values) {
            let v = self.sum.get_or_insert(0.);
            *v += x;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // In sliding-window mode `retract_batch` can bring `count` back to 0
        // while `sum` remains `Some(..)` (possibly zero or a floating-point
        // residual). Guard against that so the frame with no non-NULL values
        // yields NULL rather than NaN / ±Inf.
        let avg = if self.count == 0 {
            None
        } else {
            self.sum.map(|f| f / self.count as f64)
        };
        Ok(ScalarValue::Float64(avg))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // With no non-NULL values both fields are NULL, matching
        // `AvgGroupsAccumulator::state`
        let (count, sum) = if self.count == 0 {
            (None, None)
        } else {
            (Some(self.count), self.sum)
        };
        Ok(vec![ScalarValue::UInt64(count), ScalarValue::Float64(sum)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        // counts are summed
        self.count += sum(states[0].as_primitive::<UInt64Type>()).unwrap_or_default();

        // sums are summed
        if let Some(x) = sum(states[1].as_primitive::<Float64Type>()) {
            let v = self.sum.get_or_insert(0.);
            *v += x;
        }
        Ok(())
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<Float64Type>();
        self.count -= (values.len() - values.null_count()) as u64;
        if let Some(x) = sum(values) {
            let v = self.sum.ok_or_else(|| {
                internal_datafusion_err!("Cannot retract from AvgAccumulator with no sum")
            })?;
            self.sum = Some(v - x);
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

/// An accumulator to compute the average for decimals.
///
/// `I` is the input decimal type, `O` is the output decimal type, and `S` is the
/// type used to accumulate the sum, chosen by [`avg_sum_data_type`] so the
/// running total does not overflow.
struct DecimalAvgAccumulator<I, S, F, O = I>
where
    I: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native>,
{
    sum: Option<S::Native>,
    count: u64,
    sum_data_type: DataType,
    return_data_type: DataType,
    avg_fn: F,
    _phantom: PhantomData<(I, O)>,
}

impl<I, S, F, O> Debug for DecimalAvgAccumulator<I, S, F, O>
where
    I: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecimalAvgAccumulator")
            .field("sum", &self.sum)
            .field("count", &self.count)
            .field("sum_data_type", &self.sum_data_type)
            .field("return_data_type", &self.return_data_type)
            .finish_non_exhaustive()
    }
}

impl<I, S, F, O> DecimalAvgAccumulator<I, S, F, O>
where
    I: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native>,
{
    fn new(sum_data_type: DataType, return_data_type: DataType, avg_fn: F) -> Self {
        Self {
            sum: None,
            count: 0,
            sum_data_type,
            return_data_type,
            avg_fn,
            _phantom: PhantomData,
        }
    }
}

/// Sums `values` into the wider `S`.
///
/// Wraps on overflow, matching the `sum` aggregate and [`arrow::compute::sum`].
/// [`avg_sum_data_type`] gives `S` enough headroom that this is unreachable for
/// any realistic row count.
#[inline]
fn add_avg_sum<I, S>(sum: S::Native, value: I::Native) -> S::Native
where
    I: ArrowNumericType,
    S: ArrowNumericType,
    I::Native: Into<S::Native>,
{
    sum.add_wrapping(value.into())
}

/// Subtracts a value already represented by AVG's widened state. The wrapping
/// operation is intentional because `avg_sum_data_type` reserves the
/// documented headroom for the intermediate sum.
#[inline]
fn sub_avg_sum<I, S>(sum: S::Native, value: I::Native) -> S::Native
where
    I: ArrowNumericType,
    S: ArrowNumericType,
    I::Native: Into<S::Native>,
{
    sum.sub_wrapping(value.into())
}

fn decimal_sum_as<I, S>(values: &PrimitiveArray<I>) -> Option<S::Native>
where
    I: DecimalType + ArrowNumericType,
    S: DecimalType + ArrowNumericType,
    I::Native: Into<S::Native>,
{
    // Matches `arrow::compute::sum`: an empty or all-null input has no sum
    if values.null_count() == values.len() {
        return None;
    }

    let mut sum = S::Native::default();
    if values.null_count() == 0 {
        for value in values.values() {
            sum = add_avg_sum::<I, S>(sum, *value);
        }
    } else {
        for value in values.iter().flatten() {
            sum = add_avg_sum::<I, S>(sum, value);
        }
    }

    Some(sum)
}

impl<I, S, F, O> Accumulator for DecimalAvgAccumulator<I, S, F, O>
where
    I: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native> + Send + Sync + 'static,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<I>();
        self.count += (values.len() - values.null_count()) as u64;

        if let Some(x) = decimal_sum_as::<I, S>(values) {
            let v = self.sum.unwrap_or_default();
            self.sum = Some(add_avg_sum::<S, S>(v, x));
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // `count == 0` can occur in sliding-window mode after `retract_batch`
        // removes every contributing value. Return NULL rather than dividing
        // by zero (which would panic for integer decimal types).
        let v = if self.count == 0 {
            None
        } else {
            self.sum.map(|v| (self.avg_fn)(v, self.count)).transpose()?
        };

        ScalarValue::new_primitive::<O>(v, &self.return_data_type)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // With no non-NULL values both fields are NULL, matching
        // `AvgGroupsAccumulator::state`
        let (count, sum) = if self.count == 0 {
            (None, None)
        } else {
            (Some(self.count), self.sum)
        };
        Ok(vec![
            ScalarValue::UInt64(count),
            ScalarValue::new_primitive::<S>(sum, &self.sum_data_type)?,
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        // counts are summed
        self.count += sum(states[0].as_primitive::<UInt64Type>()).unwrap_or_default();

        // sums are summed
        if let Some(x) = sum(states[1].as_primitive::<S>()) {
            let v = self.sum.unwrap_or_default();
            self.sum = Some(add_avg_sum::<S, S>(v, x));
        }
        Ok(())
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<I>();
        self.count -= (values.len() - values.null_count()) as u64;
        if let Some(x) = decimal_sum_as::<I, S>(values) {
            let v = self.sum.unwrap_or_default();
            self.sum = Some(sub_avg_sum::<S, S>(v, x));
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

/// An accumulator to compute the average for duration values
#[derive(Debug)]
struct DurationAvgAccumulator {
    sum: Option<i64>,
    count: u64,
    time_unit: TimeUnit,
    result_unit: TimeUnit,
}

impl Accumulator for DurationAvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let array = &values[0];
        self.count += (array.len() - array.null_count()) as u64;

        let sum_value = match self.time_unit {
            TimeUnit::Second => sum(array.as_primitive::<DurationSecondType>()),
            TimeUnit::Millisecond => sum(array.as_primitive::<DurationMillisecondType>()),
            TimeUnit::Microsecond => sum(array.as_primitive::<DurationMicrosecondType>()),
            TimeUnit::Nanosecond => sum(array.as_primitive::<DurationNanosecondType>()),
        };

        if let Some(x) = sum_value {
            let v = self.sum.get_or_insert(0);
            *v += x;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // Guard against `count == 0` which can happen in sliding-window mode
        // after every contributing value has been retracted. Without this
        // check we would integer-divide by zero.
        let avg = if self.count == 0 {
            None
        } else {
            self.sum.map(|sum| sum / self.count as i64)
        };

        match self.result_unit {
            TimeUnit::Second => Ok(ScalarValue::DurationSecond(avg)),
            TimeUnit::Millisecond => Ok(ScalarValue::DurationMillisecond(avg)),
            TimeUnit::Microsecond => Ok(ScalarValue::DurationMicrosecond(avg)),
            TimeUnit::Nanosecond => Ok(ScalarValue::DurationNanosecond(avg)),
        }
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // With no non-NULL values both fields are NULL, matching
        // `AvgGroupsAccumulator::state`
        let (count, sum) = if self.count == 0 {
            (None, None)
        } else {
            (Some(self.count), self.sum)
        };
        let duration_value = match self.time_unit {
            TimeUnit::Second => ScalarValue::DurationSecond(sum),
            TimeUnit::Millisecond => ScalarValue::DurationMillisecond(sum),
            TimeUnit::Microsecond => ScalarValue::DurationMicrosecond(sum),
            TimeUnit::Nanosecond => ScalarValue::DurationNanosecond(sum),
        };

        Ok(vec![ScalarValue::UInt64(count), duration_value])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.count += sum(states[0].as_primitive::<UInt64Type>()).unwrap_or_default();

        let sum_value = match self.time_unit {
            TimeUnit::Second => sum(states[1].as_primitive::<DurationSecondType>()),
            TimeUnit::Millisecond => sum(states[1].as_primitive::<DurationMillisecondType>()),
            TimeUnit::Microsecond => sum(states[1].as_primitive::<DurationMicrosecondType>()),
            TimeUnit::Nanosecond => sum(states[1].as_primitive::<DurationNanosecondType>()),
        };

        if let Some(x) = sum_value {
            let v = self.sum.get_or_insert(0);
            *v += x;
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let array = &values[0];
        self.count -= (array.len() - array.null_count()) as u64;

        let sum_value = match self.time_unit {
            TimeUnit::Second => sum(array.as_primitive::<DurationSecondType>()),
            TimeUnit::Millisecond => sum(array.as_primitive::<DurationMillisecondType>()),
            TimeUnit::Microsecond => sum(array.as_primitive::<DurationMicrosecondType>()),
            TimeUnit::Nanosecond => sum(array.as_primitive::<DurationNanosecondType>()),
        };

        if let Some(x) = sum_value {
            let v = self.sum.ok_or_else(|| {
                internal_datafusion_err!("Cannot retract from DurationAvgAccumulator with no sum")
            })?;
            let new_sum = v.checked_sub(x).ok_or_else(|| {
                exec_datafusion_err!("Arithmetic overflow in DurationAvgAccumulator")
            })?;
            self.sum = Some(new_sum);
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

/// An accumulator to compute the average of `[PrimitiveArray<I>]`.
/// Stores values as native types, and does overflow checking
///
/// F: Function that calculates the average value from a sum of
/// S::Native and a total count
///
/// `I` is the input type, `O` is the output type, and `S` is a possibly wider
/// type used to accumulate the sum so it does not overflow.
#[derive(Debug)]
struct AvgGroupsAccumulator<I, F, S = I, O = I>
where
    I: ArrowNumericType + Send,
    O: ArrowNumericType + Send,
    S: ArrowNumericType + Send,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native> + Send + 'static,
{
    /// The type of the internal sum
    sum_data_type: DataType,

    /// The type of the returned average
    return_data_type: DataType,

    /// Count per group (use u64 to make UInt64Array)
    counts: Vec<u64>,

    /// Sums per group, stored as the native type
    sums: Vec<S::Native>,

    /// Track nulls in the input / filters
    null_state: NullState,

    /// Function that computes the final average (value / count)
    avg_fn: F,

    _phantom: PhantomData<(I, O)>,
}

impl<I, F, S, O> AvgGroupsAccumulator<I, F, S, O>
where
    I: ArrowNumericType + Send,
    O: ArrowNumericType + Send,
    S: ArrowNumericType + Send,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native> + Send + 'static,
{
    pub fn new(sum_data_type: &DataType, return_data_type: &DataType, avg_fn: F) -> Self {
        debug!(
            "AvgGroupsAccumulator ({}, sum type: {sum_data_type}) --> {return_data_type}",
            std::any::type_name::<I>()
        );

        Self {
            return_data_type: return_data_type.clone(),
            sum_data_type: sum_data_type.clone(),
            counts: vec![],
            sums: vec![],
            null_state: NullState::new(),
            avg_fn,
            _phantom: PhantomData,
        }
    }

    fn evaluate_values(
        &self,
        counts: Vec<u64>,
        sums: Vec<S::Native>,
        nulls: Option<NullBuffer>,
    ) -> Result<ArrayRef> {
        if let Some(nulls) = &nulls {
            assert_eq!(nulls.len(), sums.len());
        }
        assert_eq!(counts.len(), sums.len());

        // Don't evaluate averages with null inputs to avoid errors on null values.
        let array: PrimitiveArray<O> = if let Some(nulls) = &nulls
            && nulls.null_count() > 0
        {
            let mut builder = PrimitiveBuilder::<O>::with_capacity(nulls.len())
                .with_data_type(self.return_data_type.clone());
            let iter = sums.into_iter().zip(counts).zip(nulls.iter());

            for ((sum, count), is_valid) in iter {
                if is_valid {
                    builder.append_value((self.avg_fn)(sum, count)?)
                } else {
                    builder.append_null();
                }
            }
            builder.finish()
        } else {
            let averages: Vec<O::Native> = sums
                .into_iter()
                .zip(counts)
                .map(|(sum, count)| (self.avg_fn)(sum, count))
                .collect::<Result<Vec<_>>>()?;
            PrimitiveArray::new(averages.into(), nulls)
                .with_data_type(self.return_data_type.clone())
        };

        Ok(Arc::new(array))
    }

    fn state_values(
        &self,
        counts: Vec<u64>,
        sums: Vec<S::Native>,
        nulls: Option<NullBuffer>,
    ) -> Vec<ArrayRef> {
        let counts = UInt64Array::new(counts.into(), nulls.clone());
        let sums =
            PrimitiveArray::<S>::new(sums.into(), nulls).with_data_type(self.sum_data_type.clone());
        vec![Arc::new(counts), Arc::new(sums)]
    }
}

impl<I, F, S, O> GroupsAccumulator for AvgGroupsAccumulator<I, F, S, O>
where
    I: ArrowNumericType + Send,
    O: ArrowNumericType + Send,
    S: ArrowNumericType + Send,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native> + Send + 'static,
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        assert_eq!(values.len(), 1, "single argument to update_batch");
        let values = values[0].as_primitive::<I>();

        // increment counts, update sums
        self.counts.resize(total_num_groups, 0);
        self.sums.resize(total_num_groups, S::default_value());

        self.null_state.accumulate(
            group_indices,
            values,
            opt_filter,
            total_num_groups,
            |group_index, new_value| {
                // SAFETY: group_index is guaranteed to be in bounds
                let sum = unsafe { self.sums.get_unchecked_mut(group_index) };
                *sum = add_avg_sum::<I, S>(*sum, new_value);

                self.counts[group_index] += 1;
            },
        );

        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let counts = emit_to.take_needed(&mut self.counts);
        let sums = emit_to.take_needed(&mut self.sums);
        let nulls = self.null_state.build(emit_to);
        self.evaluate_values(counts, sums, nulls)
    }

    fn evaluate_preserving(&mut self, selection: GroupSelection<'_>) -> Result<ArrayRef> {
        debug_assert_eq!(self.counts.len(), self.sums.len());
        selection.validate_num_groups(self.counts.len())?;
        let counts = selection.iter().map(|index| self.counts[index]).collect();
        let sums = selection.iter().map(|index| self.sums[index]).collect();
        let nulls = self.null_state.build_preserving(selection)?;
        self.evaluate_values(counts, sums, nulls)
    }

    fn supports_evaluate_preserving(&self) -> bool {
        true
    }

    // return arrays for sums and counts
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let nulls = self.null_state.build(emit_to);
        let counts = emit_to.take_needed(&mut self.counts);
        let sums = emit_to.take_needed(&mut self.sums);
        Ok(self.state_values(counts, sums, nulls))
    }

    fn state_preserving(&mut self, selection: GroupSelection<'_>) -> Result<Vec<ArrayRef>> {
        debug_assert_eq!(self.counts.len(), self.sums.len());
        selection.validate_num_groups(self.counts.len())?;
        let counts = selection.iter().map(|index| self.counts[index]).collect();
        let sums = selection.iter().map(|index| self.sums[index]).collect();
        let nulls = self.null_state.build_preserving(selection)?;
        Ok(self.state_values(counts, sums, nulls))
    }

    fn supports_state_preserving(&self) -> bool {
        true
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        assert_eq!(values.len(), 2, "two arguments to merge_batch");
        // first batch is counts, second is partial sums
        let partial_counts = values[0].as_primitive::<UInt64Type>();
        let partial_sums = values[1].as_primitive::<S>();
        // update counts with partial counts
        self.counts.resize(total_num_groups, 0);
        self.null_state.accumulate(
            group_indices,
            partial_counts,
            None,
            total_num_groups,
            |group_index, partial_count| {
                // SAFETY: group_index is guaranteed to be in bounds
                let count = unsafe { self.counts.get_unchecked_mut(group_index) };
                *count += partial_count;
            },
        );

        // update sums
        self.sums.resize(total_num_groups, S::default_value());
        self.null_state.accumulate(
            group_indices,
            partial_sums,
            None,
            total_num_groups,
            |group_index, new_value: <S as ArrowPrimitiveType>::Native| {
                // SAFETY: group_index is guaranteed to be in bounds
                let sum = unsafe { self.sums.get_unchecked_mut(group_index) };
                *sum = add_avg_sum::<S, S>(*sum, new_value);
            },
        );

        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        // When the sum type equals the input type (`I == S`: `Float64`,
        // `Duration`, `Decimal256`, and any decimal whose precision already
        // leaves [`avg_sum_data_type`] enough headroom) the input is already a
        // valid sum array and is reused as is; the downcast is by Rust type, so
        // it succeeds even when precision differs. Otherwise every value is
        // widened.
        let sums = match values[0].as_any().downcast_ref::<PrimitiveArray<S>>() {
            Some(sums) => sums.clone().with_data_type(self.sum_data_type.clone()),
            None => {
                let values = values[0].as_primitive::<I>();
                // Values under null slots are widened too rather than branching per
                // element; `set_nulls` below masks them out again.
                let sums: Vec<S::Native> = values
                    .values()
                    .iter()
                    .map(|value| (*value).into())
                    .collect();
                PrimitiveArray::<S>::new(sums.into(), values.nulls().cloned())
                    .with_data_type(self.sum_data_type.clone())
            }
        };
        let counts = UInt64Array::from_value(1, sums.len());

        let nulls = filtered_null_mask(opt_filter, &sums);

        // set nulls on the arrays
        let counts = set_nulls(counts, nulls.clone());
        let sums = set_nulls(sums, nulls);

        Ok(vec![Arc::new(counts) as ArrayRef, Arc::new(sums)])
    }
    fn size(&self) -> usize {
        // Heap buffers
        self.counts.capacity() * size_of::<u64>()
            + self.sums.capacity() * size_of::<S::Native>()
            // Null tracking buffers
            + self.null_state.size()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array, DurationSecondArray,
        Float64Array,
    };
    use arrow::datatypes::{Schema, i256};

    use super::*;

    struct AvgCase {
        name: &'static str,
        values: ArrayRef,
        return_type: DataType,
        sum_type: DataType,
        expected: ScalarValue,
    }

    fn with_avg_args<R>(
        input_type: &DataType,
        return_type: &DataType,
        f: impl FnOnce(AccumulatorArgs) -> R,
    ) -> R {
        with_avg_args_distinct(input_type, return_type, false, f)
    }

    fn with_avg_args_distinct<R>(
        input_type: &DataType,
        return_type: &DataType,
        is_distinct: bool,
        f: impl FnOnce(AccumulatorArgs) -> R,
    ) -> R {
        let schema = Schema::empty();
        let expr_field = Arc::new(Field::new("a", input_type.clone(), true));
        let return_field = Arc::new(Field::new("avg", return_type.clone(), true));

        f(AccumulatorArgs {
            return_field,
            schema: &schema,
            expr_fields: &[expr_field],
            ignore_nulls: false,
            order_bys: &[],
            is_distinct,
            name: "avg",
            is_reversed: false,
            exprs: &[],
        })
    }

    fn avg_groups_accumulator(
        input_type: &DataType,
        return_type: &DataType,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        with_avg_args(input_type, return_type, |args| {
            Avg::new().create_groups_accumulator(args)
        })
    }

    fn avg_accumulator(
        input_type: &DataType,
        return_type: &DataType,
    ) -> Result<Box<dyn Accumulator>> {
        with_avg_args(input_type, return_type, |args| Avg::new().accumulator(args))
    }

    fn avg_distinct_accumulator(
        input_type: &DataType,
        return_type: &DataType,
    ) -> Result<Box<dyn Accumulator>> {
        with_avg_args_distinct(input_type, return_type, true, |args| {
            Avg::new().accumulator(args)
        })
    }

    fn avg_state_fields(input_type: &DataType, return_type: &DataType) -> Result<Vec<FieldRef>> {
        let input_field = Arc::new(Field::new("a", input_type.clone(), true));
        let return_field = Arc::new(Field::new("avg", return_type.clone(), true));

        Avg::new().state_fields(StateFieldsArgs {
            name: "avg",
            input_fields: &[input_field],
            return_field,
            ordering_fields: &[],
            is_distinct: false,
        })
    }

    fn avg_cases() -> Result<Vec<AvgCase>> {
        const ROWS: usize = 21_476;
        const DECIMAL32_VALUE: i32 = 99_999;
        const DECIMAL64_ROWS: usize = 92_235;
        const DECIMAL64_VALUE: i64 = 99_999_999_999_999;
        const DECIMAL128_ROWS: usize = 21_476;
        const DECIMAL128_VALUE: i128 = 9_999_999_999_999_999_999_999_999_999_999_999;

        Ok(vec![
            AvgCase {
                name: "float64",
                values: Arc::new(Float64Array::from(vec![10.0, 20.0])),
                return_type: DataType::Float64,
                sum_type: DataType::Float64,
                expected: ScalarValue::Float64(Some(15.0)),
            },
            AvgCase {
                name: "decimal32",
                values: Arc::new(
                    Decimal32Array::from(vec![Some(DECIMAL32_VALUE); ROWS])
                        .with_precision_and_scale(5, 0)?,
                ),
                return_type: DataType::Decimal32(9, 4),
                sum_type: DataType::Decimal64(18, 0),
                expected: ScalarValue::Decimal32(Some(DECIMAL32_VALUE * 10_000), 9, 4),
            },
            AvgCase {
                name: "decimal32_tpcds_return_amt",
                values: Arc::new(
                    Decimal32Array::from(vec![100, 200]).with_precision_and_scale(7, 2)?,
                ),
                return_type: DataType::Decimal64(11, 6),
                sum_type: DataType::Decimal128(38, 2),
                expected: ScalarValue::Decimal64(Some(1_500_000), 11, 6),
            },
            AvgCase {
                name: "decimal64_preserves_output_width",
                values: Arc::new(
                    Decimal64Array::from(vec![100, 200]).with_precision_and_scale(5, 2)?,
                ),
                return_type: DataType::Decimal64(9, 6),
                sum_type: DataType::Decimal64(18, 2),
                expected: ScalarValue::Decimal64(Some(1_500_000), 9, 6),
            },
            AvgCase {
                name: "decimal64",
                values: Arc::new(
                    Decimal64Array::from(vec![Some(DECIMAL64_VALUE); DECIMAL64_ROWS])
                        .with_precision_and_scale(14, 0)?,
                ),
                return_type: DataType::Decimal64(18, 4),
                sum_type: DataType::Decimal128(38, 0),
                expected: ScalarValue::Decimal64(Some(DECIMAL64_VALUE * 10_000), 18, 4),
            },
            AvgCase {
                name: "decimal64_widened_output",
                values: Arc::new(
                    Decimal64Array::from(vec![100, 200]).with_precision_and_scale(15, 2)?,
                ),
                return_type: DataType::Decimal128(19, 6),
                sum_type: DataType::Decimal128(38, 2),
                expected: ScalarValue::Decimal128(Some(1_500_000), 19, 6),
            },
            AvgCase {
                name: "decimal128",
                values: Arc::new(
                    Decimal128Array::from(vec![Some(DECIMAL128_VALUE); DECIMAL128_ROWS])
                        .with_precision_and_scale(34, 0)?,
                ),
                return_type: DataType::Decimal128(38, 4),
                sum_type: DataType::Decimal256(76, 0),
                expected: ScalarValue::Decimal128(Some(DECIMAL128_VALUE * 10_000), 38, 4),
            },
            AvgCase {
                name: "decimal128_bounded_output",
                values: Arc::new(
                    Decimal128Array::from(vec![100, 200]).with_precision_and_scale(35, 2)?,
                ),
                return_type: DataType::Decimal128(38, 6),
                sum_type: DataType::Decimal256(76, 2),
                expected: ScalarValue::Decimal128(Some(1_500_000), 38, 6),
            },
            AvgCase {
                name: "decimal128_max_precision_and_scale",
                values: Arc::new(
                    Decimal128Array::from(vec![100, 200]).with_precision_and_scale(38, 38)?,
                ),
                return_type: DataType::Decimal128(38, 38),
                sum_type: DataType::Decimal256(76, 38),
                expected: ScalarValue::Decimal128(Some(150), 38, 38),
            },
            AvgCase {
                name: "decimal128_bounded_scale",
                values: Arc::new(
                    Decimal128Array::from(vec![100, 200]).with_precision_and_scale(38, 35)?,
                ),
                return_type: DataType::Decimal128(38, 38),
                sum_type: DataType::Decimal256(76, 35),
                expected: ScalarValue::Decimal128(Some(150_000), 38, 38),
            },
            AvgCase {
                name: "decimal256",
                values: Arc::new(
                    Decimal256Array::from(vec![i256::from_i128(10), i256::from_i128(20)])
                        .with_precision_and_scale(50, 0)?,
                ),
                return_type: DataType::Decimal256(54, 4),
                sum_type: DataType::Decimal256(76, 0),
                expected: ScalarValue::Decimal256(Some(i256::from_i128(150_000)), 54, 4),
            },
            // A `Decimal128` whose precision leaves room for the sum stays on
            // `i128` rather than widening to the emulated `i256` arithmetic
            AvgCase {
                name: "decimal128_with_headroom",
                values: Arc::new(
                    Decimal128Array::from(vec![100_000, 200_000])
                        .with_precision_and_scale(20, 4)?,
                ),
                return_type: DataType::Decimal128(24, 8),
                sum_type: DataType::Decimal128(38, 4),
                expected: ScalarValue::Decimal128(Some(1_500_000_000), 24, 8),
            },
            // A `Decimal32` at max precision needs more than `Decimal64` can hold
            // once `DecimalAverager` scales the sum up, so it accumulates as `i128`
            AvgCase {
                name: "decimal32_max_precision",
                values: Arc::new(
                    Decimal32Array::from(vec![10, 20]).with_precision_and_scale(9, 0)?,
                ),
                return_type: DataType::Decimal64(13, 4),
                sum_type: DataType::Decimal128(38, 0),
                expected: ScalarValue::Decimal64(Some(150_000), 13, 4),
            },
            // One duration unit suffices: all four units instantiate the same
            // `S = I` generic code
            AvgCase {
                name: "duration_second",
                values: Arc::new(DurationSecondArray::from(vec![10, 20])),
                return_type: DataType::Duration(TimeUnit::Second),
                sum_type: DataType::Duration(TimeUnit::Second),
                expected: ScalarValue::DurationSecond(Some(15)),
            },
        ])
    }

    #[test]
    fn avg_decimal_return_type_and_dispatch() -> Result<()> {
        // One case for every input/sum/output combination supported by
        // `decimal_avg_dispatch`, plus the Decimal256 limit.
        let cases = [
            (DataType::Decimal32(5, 2), DataType::Decimal32(9, 6)),
            (DataType::Decimal32(6, 2), DataType::Decimal64(10, 6)),
            (DataType::Decimal64(5, 2), DataType::Decimal64(9, 6)),
            (DataType::Decimal64(6, 2), DataType::Decimal64(10, 6)),
            (DataType::Decimal64(15, 2), DataType::Decimal128(19, 6)),
            (DataType::Decimal128(25, 2), DataType::Decimal128(29, 6)),
            (DataType::Decimal128(26, 2), DataType::Decimal128(30, 6)),
            (DataType::Decimal128(35, 2), DataType::Decimal128(38, 6)),
            (DataType::Decimal128(38, 0), DataType::Decimal128(38, 4)),
            (DataType::Decimal128(38, 2), DataType::Decimal128(38, 6)),
            (DataType::Decimal128(38, 35), DataType::Decimal128(38, 38)),
            (DataType::Decimal128(38, 38), DataType::Decimal128(38, 38)),
            (DataType::Decimal256(5, 2), DataType::Decimal256(9, 6)),
            // Precision and scale remain capped at the Decimal256 limits.
            (DataType::Decimal256(76, 72), DataType::Decimal256(76, 76)),
            (DataType::Decimal256(76, 76), DataType::Decimal256(76, 76)),
        ];
        let avg = Avg::new();

        for (input, expected) in cases {
            let input_field = Arc::new(Field::new("x", input.clone(), true));
            assert_eq!(avg.return_field(&[input_field])?.data_type(), &expected);

            let mut acc = avg_accumulator(&input, &expected)?;
            assert_eq!(acc.evaluate()?.data_type(), expected);

            let mut distinct_acc = avg_distinct_accumulator(&input, &expected)?;
            assert_eq!(distinct_acc.evaluate()?.data_type(), expected);

            let mut groups_acc = avg_groups_accumulator(&input, &expected)?;
            assert_eq!(groups_acc.evaluate(EmitTo::All)?.data_type(), &expected);
        }

        Ok(())
    }

    #[test]
    fn avg_distinct_supports_wider_return_width() -> Result<()> {
        let cases: [(ArrayRef, DataType, ScalarValue); 4] = [
            (
                Arc::new(Decimal32Array::from(vec![100, 200, 200]).with_precision_and_scale(7, 2)?),
                DataType::Decimal64(11, 6),
                ScalarValue::Decimal64(Some(1_500_000), 11, 6),
            ),
            (
                Arc::new(
                    Decimal64Array::from(vec![100, 200, 200]).with_precision_and_scale(15, 2)?,
                ),
                DataType::Decimal128(19, 6),
                ScalarValue::Decimal128(Some(1_500_000), 19, 6),
            ),
            (
                Arc::new(
                    Decimal128Array::from(vec![100, 200, 200]).with_precision_and_scale(35, 2)?,
                ),
                DataType::Decimal128(38, 6),
                ScalarValue::Decimal128(Some(1_500_000), 38, 6),
            ),
            (
                Arc::new(
                    Decimal128Array::from(vec![100, 200, 200]).with_precision_and_scale(38, 35)?,
                ),
                DataType::Decimal128(38, 38),
                ScalarValue::Decimal128(Some(150_000), 38, 38),
            ),
        ];

        for (values, return_type, expected) in cases {
            let mut acc = avg_distinct_accumulator(values.data_type(), &return_type)?;
            acc.update_batch(&[values])?;
            assert_eq!(acc.evaluate()?, expected);
        }

        Ok(())
    }

    #[test]
    fn avg_accumulator_evaluate_and_state_types() -> Result<()> {
        for case in avg_cases()? {
            let input_type = case.values.data_type();
            let state_fields = avg_state_fields(input_type, &case.return_type)?;
            let mut acc = avg_accumulator(input_type, &case.return_type)?;
            acc.update_batch(std::slice::from_ref(&case.values))?;

            let state = acc.state()?;
            assert_eq!(
                &state[0].data_type(),
                state_fields[0].data_type(),
                "{}",
                case.name
            );
            assert_eq!(
                &state[1].data_type(),
                state_fields[1].data_type(),
                "{}",
                case.name
            );
            assert_eq!(acc.evaluate()?, case.expected, "{}", case.name);
        }

        Ok(())
    }

    #[test]
    fn avg_groups_state_types_match_state_fields() -> Result<()> {
        for case in avg_cases()? {
            let input_type = case.values.data_type();
            let state_fields = avg_state_fields(input_type, &case.return_type)?;
            let acc = avg_groups_accumulator(input_type, &case.return_type)?;
            let state = acc.convert_to_state(std::slice::from_ref(&case.values), None)?;

            assert_eq!(
                state_fields[0].data_type(),
                &DataType::UInt64,
                "{}",
                case.name
            );
            assert_eq!(state_fields[1].data_type(), &case.sum_type, "{}", case.name);
            assert_eq!(state[0].data_type(), &DataType::UInt64, "{}", case.name);
            assert_eq!(state[1].data_type(), &case.sum_type, "{}", case.name);
        }

        Ok(())
    }

    #[test]
    fn avg_groups_convert_to_state_roundtrip() -> Result<()> {
        for case in avg_cases()? {
            let input_type = case.values.data_type();
            let partial = avg_groups_accumulator(input_type, &case.return_type)?;
            let mut final_acc = avg_groups_accumulator(input_type, &case.return_type)?;
            let state = partial.convert_to_state(std::slice::from_ref(&case.values), None)?;
            final_acc.merge_batch(&state, &vec![0; case.values.len()], 1)?;

            let result = final_acc.evaluate(EmitTo::All)?;
            assert_eq!(result.data_type(), &case.return_type, "{}", case.name);
            assert_eq!(
                ScalarValue::try_from_array(result.as_ref(), 0)?,
                case.expected,
                "{}",
                case.name
            );
        }

        Ok(())
    }

    /// The widened return type must hold the rescaled average at the input's
    /// maximum precision.
    #[test]
    fn avg_widens_output_to_fit_rescaled_average() -> Result<()> {
        let values: ArrayRef =
            Arc::new(Decimal32Array::from(vec![999_999_999]).with_precision_and_scale(9, 0)?);
        let input_field = Arc::new(Field::new("x", values.data_type().clone(), true));
        let return_type = Avg::new().return_field(&[input_field])?.data_type().clone();
        let mut acc = avg_accumulator(values.data_type(), &return_type)?;

        acc.update_batch(&[values])?;
        assert_eq!(
            acc.evaluate()?,
            ScalarValue::Decimal64(Some(9_999_999_990_000), 13, 4)
        );

        Ok(())
    }

    #[test]
    fn avg_groups_size_excludes_accumulator_storage() -> Result<()> {
        let mut accumulator = AvgGroupsAccumulator::<Float64Type, _>::new(
            &DataType::Float64,
            &DataType::Float64,
            |sum, count| Ok(sum / count as f64),
        );

        assert_eq!(accumulator.size(), 0);

        let values = Arc::new(Float64Array::from(vec![Some(2.0), None, Some(4.0)]));
        accumulator.update_batch(&[values], &[0, 1, 2], None, 3)?;

        let expected_size = accumulator.counts.capacity() * size_of::<u64>()
            + accumulator.sums.capacity() * size_of::<f64>()
            + accumulator.null_state.size();
        assert_eq!(accumulator.size(), expected_size);
        assert!(accumulator.size() > 0);

        Ok(())
    }

    #[test]
    fn avg_groups_size_uses_sum_native_type() -> Result<()> {
        let input_type = DataType::Decimal128(26, 0);
        let sum_type = avg_sum_data_type(&input_type);
        let input_field = Arc::new(Field::new("x", input_type.clone(), true));
        let return_type = Avg::new().return_field(&[input_field])?.data_type().clone();
        assert_eq!(sum_type, DataType::Decimal256(76, 0));
        assert_eq!(return_type, DataType::Decimal128(30, 4));
        let mut accumulator = AvgGroupsAccumulator::<
            Decimal128Type,
            _,
            Decimal256Type,
            Decimal128Type,
        >::new(&sum_type, &return_type, |_, _| Ok(0_i128));

        let values = Arc::new(
            Decimal128Array::from(vec![Some(2), None, Some(4)]).with_precision_and_scale(26, 0)?,
        );
        accumulator.update_batch(&[values], &[0, 1, 2], None, 3)?;

        let expected_size = accumulator.counts.capacity() * size_of::<u64>()
            + accumulator.sums.capacity() * size_of::<i256>()
            + accumulator.null_state.size();
        assert_eq!(accumulator.size(), expected_size);

        Ok(())
    }

    #[test]
    fn average_groups_preserving_reads() -> Result<()> {
        let mut accumulator = AvgGroupsAccumulator::<Float64Type, _>::new(
            &DataType::Float64,
            &DataType::Float64,
            |sum, count| Ok(sum / count as f64),
        );
        let values = Arc::new(Float64Array::from(vec![
            Some(2.0),
            Some(4.0),
            None,
            Some(8.0),
        ]));
        accumulator.update_batch(&[values], &[0, 0, 1, 2], None, 4)?;

        let selection = GroupSelection::try_from_indices(&[2, 0, 3, 2], 4)?;
        let expected = Float64Array::from(vec![Some(8.0), Some(3.0), None, Some(8.0)]);
        for _ in 0..2 {
            assert_eq!(
                accumulator
                    .evaluate_preserving(selection)?
                    .as_primitive::<Float64Type>(),
                &expected
            );
        }

        let state = accumulator.state_preserving(selection)?;
        assert_eq!(
            state[0].as_primitive::<UInt64Type>(),
            &UInt64Array::from(vec![Some(1), Some(2), None, Some(1)])
        );
        assert_eq!(
            state[1].as_primitive::<Float64Type>(),
            &Float64Array::from(vec![Some(8.0), Some(6.0), None, Some(8.0)])
        );

        let values = Arc::new(Float64Array::from(vec![10.0, 6.0]));
        accumulator.update_batch(&[values], &[1, 3], None, 4)?;
        let expected = Float64Array::from(vec![Some(3.0), Some(10.0), Some(8.0), Some(6.0)]);
        assert_eq!(
            accumulator
                .evaluate_preserving(GroupSelection::all(4))?
                .as_primitive::<Float64Type>(),
            &expected
        );
        Ok(())
    }

    #[test]
    fn avg_decimal_return_type_negative_scales_and_boundaries() -> Result<()> {
        let avg = Avg::new();
        let cases = [
            (DataType::Decimal32(5, -2), DataType::Decimal32(9, 2)),
            (DataType::Decimal32(9, -5), DataType::Decimal64(13, -1)),
            (DataType::Decimal64(14, -3), DataType::Decimal64(18, 1)),
            (DataType::Decimal64(18, -6), DataType::Decimal128(22, -2)),
            (DataType::Decimal128(35, -2), DataType::Decimal128(38, 2)),
            (DataType::Decimal128(38, -6), DataType::Decimal128(38, -2)),
            (DataType::Decimal256(73, -2), DataType::Decimal256(76, 2)),
            (DataType::Decimal256(76, 75), DataType::Decimal256(76, 76)),
        ];
        for (input, expected) in cases {
            let input_field = Arc::new(Field::new("x", input.clone(), true));
            assert_eq!(
                avg.return_field(&[input_field])?.data_type(),
                &expected,
                "input={input}"
            );
        }
        Ok(())
    }

    #[test]
    fn avg_decimal128_bounded_empty_nulls_and_retract() -> Result<()> {
        let input_type = DataType::Decimal128(38, 2);
        let input_field = Arc::new(Field::new("x", input_type.clone(), true));
        let return_type = Avg::new().return_field(&[input_field])?.data_type().clone();
        assert_eq!(return_type, DataType::Decimal128(38, 6));

        let mut acc = avg_accumulator(&input_type, &return_type)?;
        let nulls: ArrayRef =
            Arc::new(Decimal128Array::from(vec![None, None]).with_precision_and_scale(38, 2)?);
        acc.update_batch(&[nulls])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Decimal128(None, 38, 6));

        let batch: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(100), None, Some(200)])
                .with_precision_and_scale(38, 2)?,
        );
        acc.update_batch(std::slice::from_ref(&batch))?;
        assert_eq!(
            acc.evaluate()?,
            ScalarValue::Decimal128(Some(1_500_000), 38, 6)
        );

        acc.retract_batch(&[batch])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Decimal128(None, 38, 6));
        Ok(())
    }

    #[test]
    fn decimal_averager_half_up_rounding_and_edge_cases() -> Result<()> {
        // Basic HALF_UP rounding on Decimal128 (scale_diff = 0).
        let avg = DecimalAverager::<Decimal128Type>::try_new(0, 10, 0)?;
        assert_eq!(avg.avg(3, 2)?, 2); // +1.5 -> +2
        assert_eq!(avg.avg(-3, 2)?, -2); // -1.5 -> -2
        assert_eq!(avg.avg(1, 2)?, 1); // +0.5 -> +1 (quot == 0)
        assert_eq!(avg.avg(-1, 2)?, -1); // -0.5 -> -1 (quot == 0)
        assert_eq!(avg.avg(4, 3)?, 1); // +1.333... -> +1
        assert_eq!(avg.avg(-4, 3)?, -1); // -1.333... -> -1
        assert_eq!(avg.avg(5, 3)?, 2); // +1.666... -> +2
        assert_eq!(avg.avg(-5, 3)?, -2); // -1.666... -> -2
        assert_eq!(avg.avg(0, 2)?, 0); // exact zero
        assert!(avg.avg(1, 0).is_err());
        assert!(avg.avg(1, -2).is_err());

        // Negative scale support: sum_scale = -5, target_scale = -1 (scale_diff = 4).
        let neg_scale = DecimalAverager::<Decimal128Type>::try_new(-5, 10, -1)?;
        assert_eq!(neg_scale.avg(3, 2)?, 15_000);

        // Negative scale_diff is rejected.
        assert!(DecimalAverager::<Decimal128Type>::try_new(4, 10, 2).is_err());

        // Large counts near MAX prove `2 * |rem|` cannot overflow.
        let avg32 = DecimalAverager::<Decimal32Type>::try_new(0, 9, 0)?;
        assert_eq!(avg32.avg(i32::MAX / 2, i32::MAX)?, 0); // < 0.5
        assert_eq!(avg32.avg(i32::MAX / 2 + 1, i32::MAX)?, 1); // > 0.5
        assert_eq!(avg32.avg(-(i32::MAX / 2), i32::MAX)?, 0); // > -0.5
        assert_eq!(avg32.avg(-(i32::MAX / 2 + 1), i32::MAX)?, -1); // < -0.5

        let avg64 = DecimalAverager::<Decimal64Type>::try_new(0, 18, 0)?;
        assert_eq!(avg64.avg(i64::MAX / 2, i64::MAX)?, 0);
        assert_eq!(avg64.avg(i64::MAX / 2 + 1, i64::MAX)?, 1);
        assert_eq!(avg64.avg(-(i64::MAX / 2 + 1), i64::MAX)?, -1);

        let avg128 = DecimalAverager::<Decimal128Type>::try_new(0, 38, 0)?;
        assert_eq!(avg128.avg(i128::MAX / 2, i128::MAX)?, 0);
        assert_eq!(avg128.avg(i128::MAX / 2 + 1, i128::MAX)?, 1);
        assert_eq!(avg128.avg(-(i128::MAX / 2 + 1), i128::MAX)?, -1);

        // Decimal256 half-tie (positive and negative).
        let avg256 = DecimalAverager::<Decimal256Type>::try_new(38, 38, 38)?;
        assert_eq!(
            avg256.avg(i256::from_i128(3), i256::from_i128(2))?,
            i256::from_i128(2)
        );
        assert_eq!(
            avg256.avg(i256::from_i128(-1), i256::from_i128(2))?,
            i256::from_i128(-1)
        );

        // Rounding-induced precision overflow: 99999.5 -> 100000 exceeds Decimal32(5, 0).
        let bounded32 = DecimalAverager::<Decimal64Type>::try_new(0, 5, 0)?;
        assert_eq!(bounded32.avg(199_998, 2)?, 99_999);
        assert!(bounded32.avg(199_999, 2).is_err());
        assert!(bounded32.avg(-199_999, 2).is_err());

        Ok(())
    }

    #[test]
    fn avg_decimal_distinct_and_non_distinct_half_up_rounding() -> Result<()> {
        // Decimal128(38, 38): 1e-38 and 2e-38 -> 2e-38; 0 and -1e-38 -> -1e-38.
        let pos: ArrayRef =
            Arc::new(Decimal128Array::from(vec![1, 2, 2]).with_precision_and_scale(38, 38)?);
        let neg_zero: ArrayRef =
            Arc::new(Decimal128Array::from(vec![0, -1, -1]).with_precision_and_scale(38, 38)?);
        let return_type = DataType::Decimal128(38, 38);

        let mut distinct_pos = avg_distinct_accumulator(pos.data_type(), &return_type)?;
        distinct_pos.update_batch(std::slice::from_ref(&pos))?;
        assert_eq!(
            distinct_pos.evaluate()?,
            ScalarValue::Decimal128(Some(2), 38, 38)
        );

        let mut distinct_neg = avg_distinct_accumulator(neg_zero.data_type(), &return_type)?;
        distinct_neg.update_batch(std::slice::from_ref(&neg_zero))?;
        assert_eq!(
            distinct_neg.evaluate()?,
            ScalarValue::Decimal128(Some(-1), 38, 38)
        );

        // Non-distinct: (1 + 2 + 2) / 3 = 1.666... -> 2 (HALF_UP), (-1 - 1 + 0) / 3 = -0.666... -> -1.
        let mut acc_pos = avg_accumulator(pos.data_type(), &return_type)?;
        acc_pos.update_batch(&[pos])?;
        assert_eq!(
            acc_pos.evaluate()?,
            ScalarValue::Decimal128(Some(2), 38, 38)
        );

        let mut acc_neg = avg_accumulator(neg_zero.data_type(), &return_type)?;
        acc_neg.update_batch(&[neg_zero])?;
        assert_eq!(
            acc_neg.evaluate()?,
            ScalarValue::Decimal128(Some(-1), 38, 38)
        );

        Ok(())
    }
}
