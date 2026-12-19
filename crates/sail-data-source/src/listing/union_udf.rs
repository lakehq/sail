// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, MutableArrayData, UnionArray, make_array, new_empty_array,
};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, UnionFields, UnionMode};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

/// Extracts the child slot corresponding to `type_id` from a `UnionArray`, expanding to the
/// batch length and masking all inactive rows (`row_type_id != type_id`) to `NULL` so downstream
/// `FAILFAST` temporal parsers never evaluate hidden inactive union slots.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct UnionExtractByTypeId {
    signature: Signature,
    type_id: i8,
}

impl UnionExtractByTypeId {
    pub fn new(type_id: i8) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            type_id,
        }
    }

    pub fn type_id(&self) -> i8 {
        self.type_id
    }

    fn find_child_field<'a>(&self, union_dt: &'a DataType) -> Result<&'a FieldRef> {
        let DataType::Union(fields, _) = union_dt else {
            return exec_err!("spark_union_extract_by_type_id expects Union, got {union_dt}");
        };
        fields
            .iter()
            .find_map(|(tid, f)| (tid == self.type_id).then_some(f))
            .ok_or_else(|| {
                exec_datafusion_err!("Union type_id {} not found in {union_dt}", self.type_id)
            })
    }
}

impl ScalarUDFImpl for UnionExtractByTypeId {
    fn name(&self) -> &str {
        "spark_union_extract_by_type_id"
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
        let [arg_field] = args.arg_fields else {
            return exec_err!(
                "{} expects 1 argument, got {}",
                self.name(),
                args.arg_fields.len()
            );
        };
        let child_field = self.find_child_field(arg_field.data_type())?;
        Ok(Arc::new(child_field.as_ref().clone().with_nullable(true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            ..
        } = args;
        let ([arg], [arg_field]) = (args.as_slice(), arg_fields.as_slice()) else {
            return exec_err!("{} expects 1 argument", self.name());
        };
        let child_field = self.find_child_field(arg_field.data_type())?;
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(
                child_field.data_type(),
            )));
        }

        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let array = arg.to_array(rows)?;
        let union_arr = array
            .as_any()
            .downcast_ref::<UnionArray>()
            .ok_or_else(|| exec_datafusion_err!("expected UnionArray"))?;
        let _ = self.find_child_field(union_arr.data_type())?;

        let child = union_arr.child(self.type_id);
        let child_data = child.to_data();
        let len = union_arr.len();
        let mut mutable = MutableArrayData::new(vec![&child_data], true, len);
        for r in 0..len {
            if union_arr.type_id(r) == self.type_id {
                let idx = union_arr.value_offset(r);
                let Some(end) = idx.checked_add(1).filter(|&e| e <= child.len()) else {
                    return internal_err!("UnionArray value_offset out of bounds");
                };
                mutable.try_extend(0, idx, end)?;
            } else {
                mutable.try_extend_nulls(1)?;
            }
        }
        let out = make_array(mutable.freeze());
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

/// Reassembles a `Sparse` or `Dense` `UnionArray` from the original `UnionArray` (`args[0]`,
/// supplying `type_ids`) and the `N` batch-length transformed child arrays (`args[1..=N]`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct UnionRebuild {
    signature: Signature,
    target_type: DataType,
}

impl UnionRebuild {
    pub fn new(target_type: DataType) -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            target_type,
        }
    }

    pub fn target_type(&self) -> &DataType {
        &self.target_type
    }

    fn resolve_union_fields(&self, child_fields: &[FieldRef]) -> Result<(UnionFields, UnionMode)> {
        let DataType::Union(target_fields, mode) = &self.target_type else {
            return internal_err!(
                "UnionRebuild target_type must be DataType::Union, got {}",
                self.target_type
            );
        };
        if child_fields.len() != target_fields.len() {
            return exec_err!(
                "UnionRebuild expected {} child arguments, got {}",
                target_fields.len(),
                child_fields.len()
            );
        }
        let mut tids = Vec::with_capacity(target_fields.len());
        let mut fields = Vec::with_capacity(target_fields.len());
        for ((tid, tgt_field), actual_child) in target_fields.iter().zip(child_fields.iter()) {
            tids.push(tid);
            fields.push(
                Field::new(
                    tgt_field.name(),
                    actual_child.data_type().clone(),
                    tgt_field.is_nullable() || actual_child.is_nullable(),
                )
                .with_metadata(tgt_field.metadata().clone()),
            );
        }
        let union_fields = UnionFields::try_new(tids, fields)?;
        Ok((union_fields, *mode))
    }
}

impl ScalarUDFImpl for UnionRebuild {
    fn name(&self) -> &str {
        "spark_union_rebuild"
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
        let Some((orig_field, child_fields)) = args.arg_fields.split_first() else {
            return exec_err!("{} requires at least 1 argument", self.name());
        };
        let (union_fields, mode) = self.resolve_union_fields(child_fields)?;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Union(union_fields, mode),
            orig_field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            ..
        } = args;
        let Some((_orig_field, child_fields)) = arg_fields.split_first() else {
            return exec_err!("{} requires at least 1 argument", self.name());
        };
        let (union_fields, mode) = self.resolve_union_fields(child_fields)?;
        let out_dt = DataType::Union(union_fields.clone(), mode);
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }

        let all_scalar = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalar { 1 } else { number_rows };
        let Some((orig_arg, child_args)) = args.split_first() else {
            return exec_err!("{} requires at least 1 argument", self.name());
        };
        let orig_arr = orig_arg.to_array(rows)?;
        let orig_union = orig_arr
            .as_any()
            .downcast_ref::<UnionArray>()
            .ok_or_else(|| exec_datafusion_err!("expected UnionArray"))?;
        let child_arrays: Vec<ArrayRef> = child_args
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<Result<Vec<_>>>()?;

        let len = orig_union.len();
        let type_ids = orig_union.type_ids().clone();
        let rebuilt: ArrayRef = match mode {
            UnionMode::Sparse => Arc::new(UnionArray::try_new(
                union_fields,
                type_ids,
                None,
                child_arrays,
            )?),
            UnionMode::Dense => {
                let child_datas: Vec<_> = child_arrays.iter().map(|a| a.to_data()).collect();
                let mut mutables: Vec<MutableArrayData<'_>> = child_datas
                    .iter()
                    .zip(union_fields.iter())
                    .map(|(d, (_, f))| MutableArrayData::new(vec![d], f.is_nullable(), 0))
                    .collect();
                let mut counts = vec![0usize; union_fields.len()];
                let mut offsets = Vec::with_capacity(len);
                for r in 0..len {
                    let tid = orig_union.type_id(r);
                    let Some(slot) = union_fields.iter().position(|(t, _)| t == tid) else {
                        return internal_err!("unknown union type_id {tid}");
                    };
                    let (Some(count_slot), Some(mutable)) =
                        (counts.get_mut(slot), mutables.get_mut(slot))
                    else {
                        return internal_err!("union slot out of bounds");
                    };
                    let off_i32 = i32::try_from(*count_slot)
                        .map_err(|_| exec_datafusion_err!("dense UnionArray offset overflow"))?;
                    offsets.push(off_i32);
                    *count_slot = count_slot.saturating_add(1);
                    let Some(end) = r.checked_add(1).filter(|&e| e <= len) else {
                        return internal_err!("dense UnionArray row index out of bounds");
                    };
                    mutable.try_extend(0, r, end)?;
                }
                let dense_children: Vec<ArrayRef> = mutables
                    .into_iter()
                    .map(|m| make_array(m.freeze()))
                    .collect();
                Arc::new(UnionArray::try_new(
                    union_fields,
                    type_ids,
                    Some(ScalarBuffer::from(offsets)),
                    dense_children,
                )?)
            }
        };

        if all_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                rebuilt.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(rebuilt))
        }
    }
}
