// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/7e7ae72a820e2bf87da1205b96639fba334ed2f7/datafusion/functions-aggregate/src/bit_and_or_xor.rs

//! `bit_and`, `bit_or` and `bit_xor` aggregate functions.
//!
//! The UDAF, accumulators and groups accumulators are copied from DataFusion.
//! [`SlidingBitwiseAccumulator`] is used for `bit_and` and `bit_or` over sliding
//! window frames. It keeps the count of non-null values and the count of values with
//! each bit set so that values leaving the frame can be retracted. The `bit_xor`
//! accumulator already supports retraction. [`SlidingNullAccumulator`] is used for
//! a NULL input over sliding window frames, where the result is always NULL.

use std::collections::HashSet;
use std::fmt::{Display, Formatter};
use std::hash::Hash;
use std::marker::PhantomData;
use std::mem::{size_of, size_of_val};
use std::ops::{BitAndAssign, BitOrAssign, BitXorAssign};
use std::sync::{Arc, LazyLock};

use arrow::array::{Array, ArrayRef, AsArray, downcast_integer};
use arrow::datatypes::{
    ArrowNativeType, ArrowNumericType, DataType, Field, FieldRef, Int8Type, Int16Type, Int32Type,
    Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion_common::cast::{as_list_array, as_primitive_array};
use datafusion_common::hash_utils::RandomState;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, not_impl_err};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Coercion, DistinctHandling, GroupsAccumulator,
    ReversedUDAF, Signature, TypeSignatureClass, Volatility,
};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::prim_op::PrimitiveGroupsAccumulator;
use datafusion_functions_aggregate_common::noop_accumulator::NoopAccumulator;

/// This macro helps create group accumulators based on bitwise operations typically used internally
/// and might not be necessary for users to call directly.
macro_rules! group_accumulator_helper {
    ($t:ty, $dt:expr, $opr:expr) => {
        match $opr {
            BitwiseOperationType::And => Ok(Box::new(
                PrimitiveGroupsAccumulator::<$t, _>::new($dt, |x, y| x.bitand_assign(y))
                    .with_starting_value(!0),
            )),
            BitwiseOperationType::Or => Ok(Box::new(PrimitiveGroupsAccumulator::<$t, _>::new(
                $dt,
                |x, y| x.bitor_assign(y),
            ))),
            BitwiseOperationType::Xor => Ok(Box::new(PrimitiveGroupsAccumulator::<$t, _>::new(
                $dt,
                |x, y| x.bitxor_assign(y),
            ))),
        }
    };
}

/// `accumulator_helper` is a macro accepting (ArrowPrimitiveType, BitwiseOperationType, bool)
macro_rules! accumulator_helper {
    ($t:ty, $opr:expr, $is_distinct: expr) => {
        match $opr {
            BitwiseOperationType::And => Ok(Box::<BitAndAccumulator<$t>>::default()),
            BitwiseOperationType::Or => Ok(Box::<BitOrAccumulator<$t>>::default()),
            BitwiseOperationType::Xor => {
                if $is_distinct {
                    Ok(Box::<DistinctBitXorAccumulator<$t>>::default())
                } else {
                    Ok(Box::<BitXorAccumulator<$t>>::default())
                }
            }
        }
    };
}

/// AND, OR and XOR only supports a subset of numeric types
///
/// `args` is [AccumulatorArgs]
/// `opr` is [BitwiseOperationType]
/// `is_distinct` is boolean value indicating whether the operation is distinct or not.
macro_rules! downcast_bitwise_accumulator {
    ($args:ident, $opr:expr, $is_distinct: expr) => {
        match $args.return_field.data_type() {
            DataType::Null => Ok(Box::new(NoopAccumulator::default())),
            DataType::Int8 => accumulator_helper!(Int8Type, $opr, $is_distinct),
            DataType::Int16 => accumulator_helper!(Int16Type, $opr, $is_distinct),
            DataType::Int32 => accumulator_helper!(Int32Type, $opr, $is_distinct),
            DataType::Int64 => accumulator_helper!(Int64Type, $opr, $is_distinct),
            DataType::UInt8 => accumulator_helper!(UInt8Type, $opr, $is_distinct),
            DataType::UInt16 => accumulator_helper!(UInt16Type, $opr, $is_distinct),
            DataType::UInt32 => accumulator_helper!(UInt32Type, $opr, $is_distinct),
            DataType::UInt64 => accumulator_helper!(UInt64Type, $opr, $is_distinct),
            _ => {
                not_impl_err!(
                    "{} not supported for {}: {}",
                    stringify!($opr),
                    $args.name,
                    $args.return_field.data_type()
                )
            }
        }
    };
}

pub fn bit_and_udaf() -> Arc<AggregateUDF> {
    static INSTANCE: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| {
        Arc::new(AggregateUDF::from(BitwiseOperation::new(
            BitwiseOperationType::And,
        )))
    });
    Arc::clone(&INSTANCE)
}

pub fn bit_or_udaf() -> Arc<AggregateUDF> {
    static INSTANCE: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| {
        Arc::new(AggregateUDF::from(BitwiseOperation::new(
            BitwiseOperationType::Or,
        )))
    });
    Arc::clone(&INSTANCE)
}

pub fn bit_xor_udaf() -> Arc<AggregateUDF> {
    static INSTANCE: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| {
        Arc::new(AggregateUDF::from(BitwiseOperation::new(
            BitwiseOperationType::Xor,
        )))
    });
    Arc::clone(&INSTANCE)
}

/// The different types of bitwise operations that can be performed.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub enum BitwiseOperationType {
    And,
    Or,
    Xor,
}

impl Display for BitwiseOperationType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

/// [BitwiseOperation] struct encapsulates information about a bitwise operation.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct BitwiseOperation {
    signature: Signature,
    /// `operation` indicates the type of bitwise operation to be performed.
    operation: BitwiseOperationType,
    func_name: &'static str,
}

impl BitwiseOperation {
    pub fn new(operator: BitwiseOperationType) -> Self {
        let func_name = match operator {
            BitwiseOperationType::And => "bit_and",
            BitwiseOperationType::Or => "bit_or",
            BitwiseOperationType::Xor => "bit_xor",
        };
        Self {
            operation: operator,
            signature: Signature::coercible(
                vec![Coercion::new_exact(TypeSignatureClass::Integer)],
                Volatility::Immutable,
            ),
            func_name,
        }
    }
}

impl AggregateUDFImpl for BitwiseOperation {
    fn name(&self) -> &str {
        self.func_name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let [arg] = arg_fields else {
            return exec_err!(
                "{} expects 1 argument, got {}",
                self.name(),
                arg_fields.len()
            );
        };
        Ok(Arc::new(Field::new(
            self.name(),
            arg.data_type().clone(),
            true,
        )))
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        downcast_bitwise_accumulator!(acc_args, self.operation, acc_args.is_distinct)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.input_fields[0].data_type().is_null() {
            Ok(vec![
                Field::new(
                    format_state_name(args.name, self.name()),
                    DataType::Null,
                    true,
                )
                .into(),
            ])
        } else if self.operation == BitwiseOperationType::Xor && args.is_distinct {
            Ok(vec![
                Field::new_list(
                    format_state_name(args.name, format!("{} distinct", self.name()).as_str()),
                    // See COMMENTS.md to understand why nullable is set to true
                    Field::new_list_field(args.return_type().clone(), true),
                    false,
                )
                .into(),
            ])
        } else {
            Ok(vec![
                Field::new(
                    format_state_name(args.name, self.name()),
                    args.return_field.data_type().clone(),
                    true,
                )
                .into(),
            ])
        }
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        if args.return_field.data_type().is_null() {
            // A Null input has no integer groups accumulator (see
            // create_groups_accumulator), so fall back to the scalar accumulator.
            return false;
        }
        // DISTINCT only changes the result of XOR; AND and OR are idempotent
        !(args.is_distinct && self.operation == BitwiseOperationType::Xor)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let data_type = args.return_field.data_type();
        let operation = &self.operation;
        downcast_integer! {
            data_type => (group_accumulator_helper, data_type, operation),
            _ => not_impl_err!(
                "GroupsAccumulator not supported for {} with {}",
                self.name(),
                data_type
            ),
        }
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.return_field.data_type().is_null() {
            return Ok(Box::new(SlidingNullAccumulator));
        }
        let operation = match self.operation {
            BitwiseOperationType::And => SlidingBitwiseOperation::And,
            BitwiseOperationType::Or => SlidingBitwiseOperation::Or,
            // The `bit_xor` accumulator already supports retraction.
            BitwiseOperationType::Xor => return self.accumulator(args),
        };
        match args.return_field.data_type() {
            DataType::Int8 => Ok(Box::new(SlidingBitwiseAccumulator::<Int8Type>::new(
                operation,
            ))),
            DataType::Int16 => Ok(Box::new(SlidingBitwiseAccumulator::<Int16Type>::new(
                operation,
            ))),
            DataType::Int32 => Ok(Box::new(SlidingBitwiseAccumulator::<Int32Type>::new(
                operation,
            ))),
            DataType::Int64 => Ok(Box::new(SlidingBitwiseAccumulator::<Int64Type>::new(
                operation,
            ))),
            DataType::UInt8 => Ok(Box::new(SlidingBitwiseAccumulator::<UInt8Type>::new(
                operation,
            ))),
            DataType::UInt16 => Ok(Box::new(SlidingBitwiseAccumulator::<UInt16Type>::new(
                operation,
            ))),
            DataType::UInt32 => Ok(Box::new(SlidingBitwiseAccumulator::<UInt32Type>::new(
                operation,
            ))),
            DataType::UInt64 => Ok(Box::new(SlidingBitwiseAccumulator::<UInt64Type>::new(
                operation,
            ))),
            _ => self.accumulator(args),
        }
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn distinct_handling(&self) -> DistinctHandling {
        match self.operation {
            // Bitwise AND/OR are idempotent: duplicates cannot change the
            // result. Only XOR has a distinct accumulator.
            BitwiseOperationType::And | BitwiseOperationType::Or => DistinctHandling::Insensitive,
            // XOR cancels duplicate pairs, so `DISTINCT` is meaningful.
            BitwiseOperationType::Xor => DistinctHandling::Sensitive,
        }
    }
}

struct BitAndAccumulator<T: ArrowNumericType> {
    value: Option<T::Native>,
}

impl<T: ArrowNumericType> std::fmt::Debug for BitAndAccumulator<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "BitAndAccumulator({})", T::DATA_TYPE)
    }
}

impl<T: ArrowNumericType> Default for BitAndAccumulator<T> {
    fn default() -> Self {
        Self { value: None }
    }
}

impl<T: ArrowNumericType> Accumulator for BitAndAccumulator<T>
where
    T::Native: std::ops::BitAnd<Output = T::Native>,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if let Some(x) = arrow::compute::bit_and(values[0].as_primitive::<T>()) {
            let v = self.value.get_or_insert(x);
            *v = *v & x;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::new_primitive::<T>(self.value, &T::DATA_TYPE)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

struct BitOrAccumulator<T: ArrowNumericType> {
    value: Option<T::Native>,
}

impl<T: ArrowNumericType> std::fmt::Debug for BitOrAccumulator<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "BitOrAccumulator({})", T::DATA_TYPE)
    }
}

impl<T: ArrowNumericType> Default for BitOrAccumulator<T> {
    fn default() -> Self {
        Self { value: None }
    }
}

impl<T: ArrowNumericType> Accumulator for BitOrAccumulator<T>
where
    T::Native: std::ops::BitOr<Output = T::Native>,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if let Some(x) = arrow::compute::bit_or(values[0].as_primitive::<T>()) {
            let v = self.value.get_or_insert_with(|| T::Native::usize_as(0));
            *v = *v | x;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::new_primitive::<T>(self.value, &T::DATA_TYPE)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

struct BitXorAccumulator<T: ArrowNumericType> {
    /// Running XOR of every value seen so far, starting from the identity `0`.
    /// Only meaningful when `non_null_count` is non-zero.
    value: T::Native,
    /// Number of non-NULL values currently accumulated (inserted minus retracted)
    non_null_count: usize,
}

impl<T: ArrowNumericType> std::fmt::Debug for BitXorAccumulator<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "BitXorAccumulator({})", T::DATA_TYPE)
    }
}

impl<T: ArrowNumericType> Default for BitXorAccumulator<T> {
    fn default() -> Self {
        Self {
            value: T::Native::usize_as(0),
            non_null_count: 0,
        }
    }
}

impl<T: ArrowNumericType> Accumulator for BitXorAccumulator<T>
where
    T::Native: std::ops::BitXor<Output = T::Native>,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if let Some(x) = arrow::compute::bit_xor(values[0].as_primitive::<T>()) {
            self.value = self.value ^ x;
        }
        self.non_null_count += values[0].len() - values[0].null_count();
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        // XOR is its own inverse, so the value is updated as in `update_batch`;
        // only the count of non-NULL values moves the other way
        if let Some(x) = arrow::compute::bit_xor(values[0].as_primitive::<T>()) {
            self.value = self.value ^ x;
        }
        self.non_null_count -= values[0].len() - values[0].null_count();
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // All non-NULL values may have been retracted, in which case the result is NULL
        let value = (self.non_null_count > 0).then_some(self.value);
        ScalarValue::new_primitive::<T>(value, &T::DATA_TYPE)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

struct DistinctBitXorAccumulator<T: ArrowNumericType> {
    values: HashSet<T::Native, RandomState>,
}

impl<T: ArrowNumericType> std::fmt::Debug for DistinctBitXorAccumulator<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "DistinctBitXorAccumulator({})", T::DATA_TYPE)
    }
}

impl<T: ArrowNumericType> Default for DistinctBitXorAccumulator<T> {
    fn default() -> Self {
        Self {
            values: HashSet::default(),
        }
    }
}

impl<T: ArrowNumericType> Accumulator for DistinctBitXorAccumulator<T>
where
    T::Native: std::ops::BitXor<Output = T::Native> + Hash + Eq,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }

        let array = values[0].as_primitive::<T>();
        match array.nulls().filter(|x| x.null_count() > 0) {
            Some(n) => {
                for idx in n.valid_indices() {
                    self.values.insert(array.value(idx));
                }
            }
            None => array.values().iter().for_each(|x| {
                self.values.insert(*x);
            }),
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut acc = T::Native::usize_as(0);
        for distinct_value in self.values.iter() {
            acc = acc ^ *distinct_value;
        }
        let v = (!self.values.is_empty()).then_some(acc);
        ScalarValue::new_primitive::<T>(v, &T::DATA_TYPE)
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.values.capacity() * size_of::<T::Native>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // 1. Stores aggregate state in `ScalarValue::List`
        // 2. Constructs `ScalarValue::List` state from distinct numeric stored in hash set
        let state_out = {
            let values = self
                .values
                .iter()
                .map(|x| ScalarValue::new_primitive::<T>(Some(*x), &T::DATA_TYPE))
                .collect::<Result<Vec<_>>>()?;

            let arr = ScalarValue::new_list_nullable(&values, &T::DATA_TYPE);
            vec![ScalarValue::List(arr)]
        };
        Ok(state_out)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if let Some(state) = states.first() {
            let list_arr = as_list_array(state)?;
            for arr in list_arr.iter().flatten() {
                self.update_batch(&[arr])?;
            }
        }
        Ok(())
    }
}

/// The two's complement bit pattern of the integer types supported by the
/// bitwise aggregate functions.
trait BitPattern: Copy {
    /// Returns the bit pattern zero-extended to 64 bits.
    fn to_bits(self) -> u64;
    /// Returns the value whose bit pattern is the lower bits of `bits`.
    fn from_bits(bits: u64) -> Self;
}

macro_rules! impl_bit_pattern {
    ($($t:ty => $u:ty),* $(,)?) => {
        $(
            impl BitPattern for $t {
                fn to_bits(self) -> u64 {
                    self as $u as u64
                }

                fn from_bits(bits: u64) -> Self {
                    bits as $u as $t
                }
            }
        )*
    };
}

impl_bit_pattern!(
    i8 => u8,
    i16 => u16,
    i32 => u32,
    i64 => u64,
    u8 => u8,
    u16 => u16,
    u32 => u32,
    u64 => u64,
);

#[derive(Debug, Clone, Copy)]
enum SlidingBitwiseOperation {
    And,
    Or,
}

/// An accumulator for `bit_and` and `bit_or` over sliding window frames.
///
/// A bit is set in the result of `bit_and` if every non-null value has the bit set,
/// and in the result of `bit_or` if any non-null value has the bit set. So the
/// accumulator only needs the number of non-null values and the number of values
/// with each bit set, which can be decremented when values are retracted.
struct SlidingBitwiseAccumulator<T: ArrowNumericType> {
    operation: SlidingBitwiseOperation,
    non_null_count: u64,
    bit_counts: [u64; 64],
    phantom: PhantomData<T>,
}

impl<T: ArrowNumericType> std::fmt::Debug for SlidingBitwiseAccumulator<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SlidingBitwiseAccumulator({:?}, {})",
            self.operation,
            T::DATA_TYPE
        )
    }
}

impl<T: ArrowNumericType> SlidingBitwiseAccumulator<T> {
    fn new(operation: SlidingBitwiseOperation) -> Self {
        Self {
            operation,
            non_null_count: 0,
            bit_counts: [0; 64],
            phantom: PhantomData,
        }
    }
}

impl<T> Accumulator for SlidingBitwiseAccumulator<T>
where
    T: ArrowNumericType + Send + Sync,
    T::Native: BitPattern,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for value in as_primitive_array::<T>(&values[0])?.iter().flatten() {
            self.non_null_count += 1;
            let mut bits = value.to_bits();
            while bits != 0 {
                self.bit_counts[bits.trailing_zeros() as usize] += 1;
                bits &= bits - 1;
            }
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for value in as_primitive_array::<T>(&values[0])?.iter().flatten() {
            self.non_null_count -= 1;
            let mut bits = value.to_bits();
            while bits != 0 {
                self.bit_counts[bits.trailing_zeros() as usize] -= 1;
                bits &= bits - 1;
            }
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.non_null_count == 0 {
            return ScalarValue::new_primitive::<T>(None, &T::DATA_TYPE);
        }
        let bits = self
            .bit_counts
            .iter()
            .enumerate()
            .filter(|(_, count)| match self.operation {
                SlidingBitwiseOperation::And => **count == self.non_null_count,
                SlidingBitwiseOperation::Or => **count > 0,
            })
            .fold(0u64, |bits, (i, _)| bits | (1 << i));
        ScalarValue::new_primitive::<T>(Some(T::Native::from_bits(bits)), &T::DATA_TYPE)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

/// An accumulator for a NULL input over sliding window frames.
///
/// Every input value is NULL, so the result is always NULL and nothing needs to be
/// tracked when values are retracted.
#[derive(Debug)]
struct SlidingNullAccumulator;

impl Accumulator for SlidingNullAccumulator {
    fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
        Ok(())
    }

    fn retract_batch(&mut self, _values: &[ArrayRef]) -> Result<()> {
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Null)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Null])
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
        Ok(())
    }
}
