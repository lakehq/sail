// SPDX-License-Identifier: Apache-2.0

/// Spark-compatible `aggregate(array, zero, merge[, finish])` higher-order function.
///
/// Spark semantics: see `ArrayAggregate` in
/// `sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/higherOrderFunctions.scala`.
/// The merge lambda is a left fold over each array, the accumulator is always
/// typed nullable, a `NULL` array returns `NULL`, and the merge result must
/// structurally match the zero value type ignoring nested nullability.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, MutableArrayData, OffsetSizeTrait, UInt64Array, make_array,
    new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::take_arrays;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::utils::{adjust_offsets_for_slice, list_values, take_function_args};
use datafusion_common::{Result, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaArgument, LambdaParametersProgress, ValueOrLambda, Volatility,
};
use sail_common_datafusion::array::record_batch::cast_array_positionally_recursively;
use sail_common_datafusion::data_type::equals_structurally_ignore_nullability;
use sail_common_datafusion::metadata::field_with_type_metadata;
use sail_common_datafusion::schema::nullable_query_field;

/// Builds the Spark-compatible nullable accumulator field for `aggregate`,
/// widening nested nullability while preserving Arrow container invariants and
/// opaque logical storage types.
pub fn accumulator_field(name: impl Into<String>, zero: &Field) -> FieldRef {
    Arc::new(nullable_query_field(&field_with_type_metadata(
        name, zero, true,
    )))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayAggregate {
    signature: HigherOrderSignature,
    element_first: bool,
    return_metadata: Option<BTreeMap<String, String>>,
}

impl Default for ArrayAggregate {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayAggregate {
    pub fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Lambda(()),
                    ValueOrLambda::Lambda(()),
                ],
                Volatility::Immutable,
            ),
            element_first: false,
            return_metadata: None,
        }
    }

    pub fn new_element_first() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Lambda(()),
                    ValueOrLambda::Lambda(()),
                ],
                Volatility::Immutable,
            ),
            element_first: true,
            return_metadata: None,
        }
    }

    pub fn with_return_metadata(mut self, metadata: Option<BTreeMap<String, String>>) -> Self {
        self.return_metadata = metadata.filter(|m| !m.is_empty());
        self
    }

    pub fn return_metadata(&self) -> Option<&BTreeMap<String, String>> {
        self.return_metadata.as_ref()
    }

    pub fn is_element_first(&self) -> bool {
        self.element_first
    }
}

impl HigherOrderUDFImpl for ArrayAggregate {
    fn name(&self) -> &str {
        "aggregate"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let (list, zero, has_finish) = match fields {
            [
                ValueOrLambda::Value(list),
                ValueOrLambda::Value(zero),
                ValueOrLambda::Lambda(_merge),
            ] => (list, zero, false),
            [
                ValueOrLambda::Value(list),
                ValueOrLambda::Value(zero),
                ValueOrLambda::Lambda(_merge),
                ValueOrLambda::Lambda(_finish),
            ] => (list, zero, true),
            _ => {
                return plan_err!(
                    "{} expects value, value, lambda[, lambda] arguments",
                    self.name()
                );
            }
        };

        let element = list_element_field(self.name(), list.data_type())?;
        let acc = accumulator_field("", zero);
        let merge_params = if self.element_first {
            vec![element, Arc::clone(&acc)]
        } else {
            vec![Arc::clone(&acc), element]
        };
        let mut params = vec![merge_params];
        if has_finish {
            params.push(vec![acc]);
        }
        Ok(LambdaParametersProgress::Complete(params))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (list, zero, merge, finish) = aggregate_args(self.name(), args.arg_fields)?;
        list_element_field(self.name(), list.data_type())?;

        if !equals_structurally_ignore_nullability(zero.data_type(), merge.data_type()) {
            return plan_err!(
                "{} merge lambda result type must match zero value type, got {} and {}",
                self.name(),
                merge.data_type(),
                zero.data_type()
            );
        }

        // DataFusion 56's `Expr::HigherOrderFunction::to_field` constructs lambda
        // fields without top-level metadata (`body.get_type()` + `body.nullable()`),
        // whereas physical planning keeps `body.return_field()`. Do not copy
        // `finish.metadata()` here so logical and physical schemas stay identical.
        let mut field = Field::new(
            "",
            finish.data_type().clone(),
            list.is_nullable() || finish.is_nullable(),
        );
        if let Some(meta) = &self.return_metadata {
            field = field.with_metadata(
                meta.iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect::<HashMap<_, _>>(),
            );
        }
        Ok(Arc::new(field))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(args.return_type())));
        }

        let (list, zero, merge, finish) = aggregate_args(self.name(), &args.args)?;
        let (_, zero_field, _, _) = aggregate_args(self.name(), &args.arg_fields)?;
        let list_array = list.to_array(args.number_rows)?;
        let zero_array = zero.to_array(args.number_rows)?;
        let acc_field = accumulator_field("", zero_field);
        let acc = coerce_structurally(self.name(), &zero_array, acc_field.data_type())?;
        let values = list_values(&list_array)?;

        let output = match list_array.data_type() {
            DataType::List(_) => {
                let list = list_array.as_list::<i32>();
                aggregate_offsets(
                    self.name(),
                    args.number_rows,
                    list.nulls(),
                    &adjust_offsets_for_slice(list),
                    values,
                    acc,
                    merge,
                    finish,
                    self.element_first,
                    args.return_type(),
                )?
            }
            DataType::LargeList(_) => {
                let list = list_array.as_list::<i64>();
                aggregate_offsets(
                    self.name(),
                    args.number_rows,
                    list.nulls(),
                    &adjust_offsets_for_slice(list),
                    values,
                    acc,
                    merge,
                    finish,
                    self.element_first,
                    args.return_type(),
                )?
            }
            other => return exec_err!("{} expected list, got {other}", self.name()),
        };

        Ok(ColumnarValue::Array(output))
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [list, zero] = take_function_args(self.name(), arg_types)?;
        Ok(vec![coerce_list_type(self.name(), list)?, zero.clone()])
    }
}

fn aggregate_args<'a, V: std::fmt::Debug, L: std::fmt::Debug>(
    name: &str,
    args: &'a [ValueOrLambda<V, L>],
) -> Result<(&'a V, &'a V, &'a L, &'a L)> {
    let [list, zero, merge, finish] = take_function_args(name, args)?;
    let (
        ValueOrLambda::Value(list),
        ValueOrLambda::Value(zero),
        ValueOrLambda::Lambda(merge),
        ValueOrLambda::Lambda(finish),
    ) = (list, zero, merge, finish)
    else {
        return plan_err!("{name} expects value, value, lambda, lambda arguments");
    };
    Ok((list, zero, merge, finish))
}

fn coerce_list_type(name: &str, data_type: &DataType) -> Result<DataType> {
    match data_type {
        DataType::List(_) | DataType::LargeList(_) => Ok(data_type.clone()),
        DataType::ListView(field) | DataType::FixedSizeList(field, _) => {
            Ok(DataType::List(Arc::clone(field)))
        }
        DataType::LargeListView(field) => Ok(DataType::LargeList(Arc::clone(field))),
        _ => plan_err!("{name} expected a list as first argument, got {data_type}"),
    }
}

fn list_element_field(name: &str, data_type: &DataType) -> Result<FieldRef> {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => Ok(Arc::clone(field)),
        other => plan_err!("{name} expected a list as first argument, got {other}"),
    }
}

#[expect(clippy::too_many_arguments)]
fn aggregate_offsets<O: OffsetSizeTrait>(
    name: &str,
    number_rows: usize,
    nulls: Option<&NullBuffer>,
    offsets: &OffsetBuffer<O>,
    values: ArrayRef,
    mut acc: ArrayRef,
    merge: &LambdaArgument,
    finish: &LambdaArgument,
    element_first: bool,
    return_type: &DataType,
) -> Result<ArrayRef> {
    let max_len = (0..number_rows)
        .filter(|&row| !is_row_null(nulls, row))
        .map(|row| offsets[row + 1].as_usize() - offsets[row].as_usize())
        .max()
        .unwrap_or(0);

    // Reused across depth iterations: `number_rows` is the tight upper bound on the
    // per-depth row count (reached at depth 0), so one allocation up front and a
    // `clear()` per depth avoids a fresh allocation and growth reallocs per depth.
    let mut rows = Vec::with_capacity(number_rows);
    let mut value_indices = Vec::with_capacity(number_rows);
    for depth in 0..max_len {
        rows.clear();
        value_indices.clear();
        for row in 0..number_rows {
            if is_row_null(nulls, row) {
                continue;
            }
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            if start + depth < end {
                rows.push(row as u64);
                value_indices.push((start + depth) as u64);
            }
        }
        if rows.is_empty() {
            continue;
        }

        let row_indices = UInt64Array::from_iter_values(rows.iter().copied());
        let value_index_array = UInt64Array::from_iter_values(value_indices.iter().copied());
        let acc_param = take_one(&acc, &row_indices)?;
        let value_param = take_one(&values, &value_index_array)?;
        let acc_arg = || Ok(Arc::clone(&acc_param));
        let value_arg = || Ok(Arc::clone(&value_param));
        let params: [&dyn Fn() -> Result<ArrayRef>; 2] = if element_first {
            [&value_arg, &acc_arg]
        } else {
            [&acc_arg, &value_arg]
        };
        let next_acc = merge
            .evaluate(&params, |arrays| {
                Ok(take_arrays(arrays, &row_indices, None)?)
            })?
            .into_array(rows.len())?;

        acc = scatter_updates(name, &acc, &next_acc, &rows)?;
    }

    let non_null_rows = (0..number_rows)
        .filter(|&row| !is_row_null(nulls, row))
        .map(|row| row as u64)
        .collect::<Vec<_>>();
    if non_null_rows.is_empty() {
        return Ok(new_null_array(return_type, number_rows));
    }

    if non_null_rows.len() == number_rows {
        let finished = evaluate_finish(finish, acc, number_rows, |arrays| Ok(arrays.to_vec()))?;
        return coerce_structurally(name, &finished, return_type);
    }

    let row_indices = UInt64Array::from_iter_values(non_null_rows.iter().copied());
    let acc_param = take_one(&acc, &row_indices)?;
    let finished = evaluate_finish(finish, acc_param, non_null_rows.len(), |arrays| {
        Ok(take_arrays(arrays, &row_indices, None)?)
    })?;
    let nulls = new_null_array(return_type, number_rows);
    scatter_updates(name, &nulls, &finished, &non_null_rows)
}

fn evaluate_finish(
    finish: &LambdaArgument,
    acc: ArrayRef,
    number_rows: usize,
    spread_captures: impl FnOnce(&[ArrayRef]) -> Result<Vec<ArrayRef>>,
) -> Result<ArrayRef> {
    let acc_arg = || Ok(Arc::clone(&acc));
    let params: [&dyn Fn() -> Result<ArrayRef>; 1] = [&acc_arg];
    finish
        .evaluate(&params, spread_captures)?
        .into_array(number_rows)
}

fn take_one(array: &ArrayRef, indices: &UInt64Array) -> Result<ArrayRef> {
    let mut arrays = take_arrays(std::slice::from_ref(array), indices, None)?;
    arrays
        .pop()
        .ok_or_else(|| datafusion_common::internal_datafusion_err!("take returned no arrays"))
}

fn coerce_structurally(name: &str, array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target_type {
        Ok(Arc::clone(array))
    } else if equals_structurally_ignore_nullability(target_type, array.data_type()) {
        Ok(cast_array_positionally_recursively(array, target_type)?)
    } else {
        exec_err!(
            "{name} internal error: cannot align type {} with target type {}",
            array.data_type(),
            target_type
        )
    }
}

fn scatter_updates(
    name: &str,
    base: &ArrayRef,
    updates: &ArrayRef,
    rows: &[u64],
) -> Result<ArrayRef> {
    if updates.len() != rows.len() {
        return exec_err!(
            "{name} internal error: update length {} does not match row count {}",
            updates.len(),
            rows.len()
        );
    }

    let base_data = base.to_data();
    let coerced_updates = coerce_structurally(name, updates, base.data_type())?;
    let update_data = coerced_updates.to_data();
    let mut mutable = MutableArrayData::try_new(vec![&base_data, &update_data], false, base.len())?;
    let mut base_start = 0usize;
    for (update_index, row) in rows.iter().enumerate() {
        let row = *row as usize;
        if row < base_start || row >= base.len() {
            return exec_err!("{name} internal error: invalid scatter row {row}");
        }
        if base_start < row {
            mutable.try_extend(0, base_start, row)?;
        }
        mutable.try_extend(1, update_index, update_index + 1)?;
        base_start = row + 1;
    }
    if base_start < base.len() {
        mutable.try_extend(0, base_start, base.len())?;
    }
    Ok(make_array(mutable.freeze()))
}

fn is_row_null(nulls: Option<&NullBuffer>, row: usize) -> bool {
    nulls.map(|n| n.is_null(row)).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::array::{
        Array, FixedSizeListArray, Int32Array, Int64Array, LargeListArray, ListArray, MapArray,
        RecordBatch, StringArray, StructArray,
    };
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
    use datafusion_common::DFSchema;
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::expr::{HigherOrderFunction, LambdaVariable};
    use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion_expr::{
        ColumnarValue, Expr, HigherOrderUDF, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
        ScalarUDFImpl, Signature, Volatility, col, lambda,
    };
    use datafusion_physical_expr::create_physical_expr;

    use super::*;

    type EvalFn = Arc<dyn Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync>;

    struct StubUdf {
        name: String,
        signature: Signature,
        return_field: FieldRef,
        eval: EvalFn,
    }

    impl std::fmt::Debug for StubUdf {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("StubUdf").field("name", &self.name).finish()
        }
    }

    impl PartialEq for StubUdf {
        fn eq(&self, other: &Self) -> bool {
            self.name == other.name && self.return_field == other.return_field
        }
    }

    impl Eq for StubUdf {}

    impl std::hash::Hash for StubUdf {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.name.hash(state);
            self.return_field.hash(state);
        }
    }

    impl ScalarUDFImpl for StubUdf {
        fn name(&self) -> &str {
            &self.name
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(self.return_field.data_type().clone())
        }

        fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
            Ok(Arc::clone(&self.return_field))
        }

        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let arrays = args
                .args
                .iter()
                .map(|arg| arg.clone().into_array(args.number_rows))
                .collect::<Result<Vec<_>>>()?;
            let result = (self.eval)(&arrays)?;
            Ok(ColumnarValue::Array(result))
        }
    }

    fn stub_udf(
        name: &str,
        arg_count: usize,
        return_field: FieldRef,
        eval: impl Fn(&[ArrayRef]) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> ScalarUDF {
        ScalarUDF::new_from_impl(StubUdf {
            name: name.to_string(),
            signature: Signature::any(arg_count, Volatility::Immutable),
            return_field,
            eval: Arc::new(eval),
        })
    }

    fn map_type(value_nullable: bool, value_type: DataType) -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", DataType::Utf8, false)),
                        Arc::new(Field::new("value", value_type, value_nullable)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        )
    }

    fn make_i64_map_array(
        entries_per_row: &[Vec<(&str, Option<i64>)>],
        value_nullable: bool,
    ) -> Result<MapArray> {
        let mut keys = Vec::new();
        let mut values = Vec::new();
        let mut lengths = Vec::with_capacity(entries_per_row.len());
        for row in entries_per_row {
            lengths.push(row.len());
            for (k, v) in row {
                keys.push(*k);
                values.push(*v);
            }
        }
        let key_arr: ArrayRef = Arc::new(StringArray::from(keys));
        let val_arr: ArrayRef = if value_nullable {
            Arc::new(Int64Array::from(values))
        } else {
            let non_null: Vec<i64> = values
                .into_iter()
                .map(|v| {
                    v.ok_or_else(|| {
                        datafusion_common::exec_datafusion_err!("expected non-null value")
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(Int64Array::from(non_null))
        };
        let entries = StructArray::try_new_with_length(
            vec![
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(Field::new("value", DataType::Int64, value_nullable)),
            ]
            .into(),
            vec![key_arr, val_arr],
            None,
            key_len(entries_per_row),
        )?;
        Ok(MapArray::try_new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_lengths(lengths),
            entries,
            None,
            false,
        )?)
    }

    fn key_len(rows: &[Vec<(&str, Option<i64>)>]) -> usize {
        rows.iter().map(Vec::len).sum()
    }

    fn eval_aggregate(
        func: ArrayAggregate,
        list: ArrayRef,
        zero: ArrayRef,
        merge_params: &[&str],
        merge_body: Expr,
        finish_param: &str,
        finish_body: Option<Expr>,
    ) -> Result<(FieldRef, ArrayRef)> {
        let list_field = Field::new("arr", list.data_type().clone(), true);
        let zero_field = Field::new("zero", zero.data_type().clone(), true);
        let df_schema = DFSchema::from_unqualified_fields(
            vec![list_field.clone(), zero_field.clone()].into(),
            HashMap::new(),
        )?;

        let udf = Arc::new(HigherOrderUDF::new_from_impl(func));
        let acc_field = accumulator_field(finish_param, &zero_field);
        let finish_expr = finish_body.unwrap_or_else(|| {
            Expr::LambdaVariable(LambdaVariable::new(
                finish_param.to_string(),
                Some(Arc::clone(&acc_field)),
            ))
        });

        let expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
            udf,
            vec![
                col("arr"),
                col("zero"),
                lambda(merge_params.iter().copied(), merge_body),
                lambda([finish_param], finish_expr),
            ],
        ))
        .resolve_lambda_variables(&df_schema)?
        .data;

        let physical = create_physical_expr(
            &expr,
            &df_schema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?;
        let arrow_schema = Arc::clone(df_schema.inner());
        let return_field = physical.return_field(&arrow_schema)?;
        let batch = RecordBatch::try_new(arrow_schema, vec![list, zero])?;
        let out = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
        Ok((return_field, out))
    }

    #[test]
    fn aggregate_map_merge_stricter_nullability() -> Result<()> {
        // Issue #3274: accumulator map has nullable values while merge returns non-null values.
        let inner_maps = make_i64_map_array(
            &[
                vec![("a", Some(1))],
                vec![("a", Some(2)), ("b", Some(3))],
                vec![("c", Some(5))],
            ],
            false,
        )?;
        let list_offsets = OffsetBuffer::<i32>::from_lengths(vec![2, 0, 0, 1]);
        let list_nulls = Some(NullBuffer::from(vec![true, true, false, true]));
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(inner_maps.data_type().clone(), true)),
            list_offsets,
            Arc::new(inner_maps),
            list_nulls,
        )?);
        let zero: ArrayRef = Arc::new(make_i64_map_array(&[vec![], vec![], vec![], vec![]], true)?);

        let non_null_map_field = Arc::new(Field::new("m", map_type(false, DataType::Int64), false));
        let merge_udf = stub_udf("sum_map", 2, non_null_map_field, |args| {
            let acc = args[0].as_map();
            let elem = args[1].as_map();
            let mut rows = Vec::with_capacity(acc.len());
            for row in 0..acc.len() {
                let mut merged = std::collections::BTreeMap::<String, i64>::new();
                for s in [acc.value(row), elem.value(row)] {
                    let ks = s.column(0).as_string::<i32>();
                    let vs = s
                        .column(1)
                        .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
                    for idx in 0..s.len() {
                        let k = ks.value(idx).to_string();
                        let v = if vs.is_null(idx) { 0 } else { vs.value(idx) };
                        *merged.entry(k).or_insert(0) += v;
                    }
                }
                rows.push(
                    merged
                        .into_iter()
                        .map(|(k, v)| (k, Some(v)))
                        .collect::<Vec<_>>(),
                );
            }
            let borrowed: Vec<Vec<(&str, Option<i64>)>> = rows
                .iter()
                .map(|r| r.iter().map(|(k, v)| (k.as_str(), *v)).collect())
                .collect();
            Ok(Arc::new(make_i64_map_array(&borrowed, false)?) as ArrayRef)
        });

        let acc_var = Expr::LambdaVariable(LambdaVariable::new("acc".to_string(), None));
        let elem_var = Expr::LambdaVariable(LambdaVariable::new("x".to_string(), None));
        let (field, out) = eval_aggregate(
            ArrayAggregate::new(),
            list,
            zero,
            &["acc", "x"],
            merge_udf.call(vec![acc_var, elem_var]),
            "acc",
            None,
        )?;

        assert_eq!(field.data_type(), &map_type(true, DataType::Int64));
        let out_map = out.as_map();
        assert_eq!(out_map.len(), 4);
        assert!(out_map.is_null(2));
        assert_eq!(out_map.value_length(1), 0);
        let row0_s = out_map.value(0);
        assert_eq!(row0_s.len(), 2);
        assert_eq!(row0_s.column(0).as_string::<i32>().value(0), "a");
        assert_eq!(
            row0_s
                .column(1)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            3
        );
        assert_eq!(row0_s.column(0).as_string::<i32>().value(1), "b");
        assert_eq!(
            row0_s
                .column(1)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(1),
            3
        );
        let row3_s = out_map.value(3);
        assert_eq!(row3_s.len(), 1);
        assert_eq!(row3_s.column(0).as_string::<i32>().value(0), "c");
        assert_eq!(
            row3_s
                .column(1)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            5
        );

        // Also test LargeList with zero-row batch.
        let large_empty_list: ArrayRef = Arc::new(LargeListArray::new_null(
            Arc::new(Field::new_list_field(
                map_type(false, DataType::Int64),
                true,
            )),
            0,
        ));
        let empty_zero: ArrayRef = Arc::new(make_i64_map_array(&[], true)?);
        let acc_var = Expr::LambdaVariable(LambdaVariable::new("acc".to_string(), None));
        let elem_var = Expr::LambdaVariable(LambdaVariable::new("x".to_string(), None));
        let (empty_field, empty_out) = eval_aggregate(
            ArrayAggregate::new(),
            large_empty_list,
            empty_zero,
            &["acc", "x"],
            merge_udf.call(vec![acc_var, elem_var]),
            "acc",
            None,
        )?;
        assert_eq!(empty_field.data_type(), &map_type(true, DataType::Int64));
        assert_eq!(empty_out.len(), 0);
        Ok(())
    }

    #[test]
    fn aggregate_map_zero_non_nullable_widened_for_nullable_merge() -> Result<()> {
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int64, true)),
            OffsetBuffer::from_lengths([2, 0]),
            Arc::new(Int64Array::from(vec![Some(1), None])),
            None,
        )?);
        let zero: ArrayRef = Arc::new(make_i64_map_array(
            &[vec![("a", Some(0))], vec![("a", Some(0))]],
            false,
        )?);

        let nullable_map_field = Arc::new(Field::new("m", map_type(true, DataType::Int64), false));
        let merge_udf = stub_udf("set_val", 2, nullable_map_field, |args| {
            // Confirm `acc` inside merge already has widened nullable map values.
            assert_eq!(args[0].data_type(), &map_type(true, DataType::Int64));
            let elems = args[1].as_primitive::<datafusion::arrow::datatypes::Int64Type>();
            let rows = (0..elems.len())
                .map(|idx| vec![("a", (!elems.is_null(idx)).then(|| elems.value(idx)))])
                .collect::<Vec<_>>();
            Ok(Arc::new(make_i64_map_array(&rows, true)?) as ArrayRef)
        });

        let acc_var = Expr::LambdaVariable(LambdaVariable::new("acc".to_string(), None));
        let elem_var = Expr::LambdaVariable(LambdaVariable::new("x".to_string(), None));
        let (field, out) = eval_aggregate(
            ArrayAggregate::new(),
            list,
            zero,
            &["acc", "x"],
            merge_udf.call(vec![acc_var, elem_var]),
            "acc",
            None,
        )?;

        assert_eq!(field.data_type(), &map_type(true, DataType::Int64));
        let out_map = out.as_map();
        assert_eq!(out_map.data_type(), &map_type(true, DataType::Int64));
        assert!(out_map.value(0).column(1).is_null(0));
        assert_eq!(
            out_map
                .value(1)
                .column(1)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            0
        );
        Ok(())
    }

    #[test]
    fn aggregate_struct_positional_swapped_names_and_partial_null_finish() -> Result<()> {
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::from_lengths([1, 0]),
            Arc::new(Int32Array::from(vec![Some(10)])),
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let zero_struct_fields: Fields = vec![
            Arc::new(Field::new("a", DataType::Int32, false)),
            Arc::new(Field::new("b", DataType::Int32, false)),
        ]
        .into();
        let zero: ArrayRef = Arc::new(StructArray::try_new(
            zero_struct_fields,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![3, 4])),
            ],
            None,
        )?);

        // Merge returns swapped field names ("b" nullable, "a" non-nullable) with positional values.
        let swapped_struct_field = Arc::new(Field::new(
            "s",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("b", DataType::Int32, true)),
                    Arc::new(Field::new("a", DataType::Int32, false)),
                ]
                .into(),
            ),
            false,
        ));
        let merge_udf = stub_udf("swap_struct", 2, swapped_struct_field, |args| {
            let acc_struct = args[0].as_struct();
            let elems = args[1].as_primitive::<datafusion::arrow::datatypes::Int32Type>();
            let first = (0..acc_struct.len())
                .map(|_| None::<i32>)
                .collect::<Vec<_>>();
            let second = (0..acc_struct.len())
                .map(|i| {
                    acc_struct
                        .column(1)
                        .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                        .value(i)
                        + elems.value(i)
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(StructArray::try_new(
                vec![
                    Arc::new(Field::new("b", DataType::Int32, true)),
                    Arc::new(Field::new("a", DataType::Int32, false)),
                ]
                .into(),
                vec![
                    Arc::new(Int32Array::from(first)),
                    Arc::new(Int32Array::from(second)),
                ],
                None,
            )?) as ArrayRef)
        });

        // 4-arg finish narrowing back to non-nullable struct field "v" with partial-null list column.
        let finish_struct_field = Arc::new(Field::new(
            "out",
            DataType::Struct(vec![Arc::new(Field::new("v", DataType::Int32, false))].into()),
            false,
        ));
        let finish_udf = stub_udf(
            "finish_non_null",
            1,
            Arc::clone(&finish_struct_field),
            |args| {
                let acc = args[0].as_struct();
                let a = acc
                    .column(0)
                    .as_primitive::<datafusion::arrow::datatypes::Int32Type>();
                let b = acc
                    .column(1)
                    .as_primitive::<datafusion::arrow::datatypes::Int32Type>();
                let vals = (0..acc.len())
                    .map(|i| {
                        let av = if a.is_null(i) { -1 } else { a.value(i) };
                        av + b.value(i)
                    })
                    .collect::<Vec<_>>();
                Ok(Arc::new(StructArray::try_new(
                    vec![Arc::new(Field::new("v", DataType::Int32, false))].into(),
                    vec![Arc::new(Int32Array::from(vals))],
                    None,
                )?) as ArrayRef)
            },
        );

        let acc_var = Expr::LambdaVariable(LambdaVariable::new("acc".to_string(), None));
        let elem_var = Expr::LambdaVariable(LambdaVariable::new("x".to_string(), None));
        let finish_acc_var = Expr::LambdaVariable(LambdaVariable::new("acc".to_string(), None));
        let (field, out) = eval_aggregate(
            ArrayAggregate::new(),
            list,
            zero,
            &["acc", "x"],
            merge_udf.call(vec![acc_var, elem_var]),
            "acc",
            Some(finish_udf.call(vec![finish_acc_var])),
        )?;

        assert_eq!(field.data_type(), finish_struct_field.data_type());
        assert!(field.is_nullable());
        let out_struct = out.as_struct();
        assert_eq!(out_struct.len(), 2);
        assert!(!out_struct.is_null(0));
        assert!(out_struct.is_null(1));
        assert_eq!(
            out_struct
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .value(0),
            -1 + 13
        );
        Ok(())
    }

    #[test]
    fn aggregate_fixed_size_list_and_sliced_zero() -> Result<()> {
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::new(Int32Array::from(vec![5, 6])),
            None,
        )?);
        let zero_struct_ty =
            DataType::Struct(vec![Arc::new(Field::new("k", DataType::Int32, false))].into());
        let zero_inner = Arc::new(StructArray::try_new(
            vec![Arc::new(Field::new("k", DataType::Int32, false))].into(),
            vec![Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5]))],
            None,
        )?) as ArrayRef;
        let full_zero: ArrayRef = Arc::new(FixedSizeListArray::try_new_with_length(
            Arc::new(Field::new_list_field(zero_struct_ty, false)),
            2,
            zero_inner,
            None,
            3,
        )?);
        let sliced_zero = full_zero.slice(1, 2);

        let merge_struct_ty =
            DataType::Struct(vec![Arc::new(Field::new("k2", DataType::Int32, true))].into());
        let merge_fsl_field = Arc::new(Field::new(
            "f",
            DataType::FixedSizeList(
                Arc::new(Field::new_list_field(merge_struct_ty.clone(), true)),
                2,
            ),
            false,
        ));
        let merge_udf = stub_udf("update_fsl", 2, merge_fsl_field, move |args| {
            let elems = args[1].as_primitive::<datafusion::arrow::datatypes::Int32Type>();
            let mut vals = Vec::with_capacity(elems.len() * 2);
            for i in 0..elems.len() {
                vals.push(Some(elems.value(i)));
                vals.push(None);
            }
            let inner = Arc::new(StructArray::try_new(
                vec![Arc::new(Field::new("k2", DataType::Int32, true))].into(),
                vec![Arc::new(Int32Array::from(vals))],
                None,
            )?) as ArrayRef;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::new(Field::new_list_field(merge_struct_ty.clone(), true)),
                2,
                inner,
                None,
                elems.len(),
            )?) as ArrayRef)
        });

        let acc_var = Expr::LambdaVariable(LambdaVariable::new("acc".to_string(), None));
        let elem_var = Expr::LambdaVariable(LambdaVariable::new("x".to_string(), None));
        let (field, out) = eval_aggregate(
            ArrayAggregate::new(),
            list,
            sliced_zero,
            &["acc", "x"],
            merge_udf.call(vec![acc_var, elem_var]),
            "acc",
            None,
        )?;

        let expected_ty = DataType::FixedSizeList(
            Arc::new(Field::new_list_field(
                DataType::Struct(vec![Arc::new(Field::new("k", DataType::Int32, true))].into()),
                true,
            )),
            2,
        );
        assert_eq!(field.data_type(), &expected_ty);
        let out_fsl = out
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .ok_or_else(|| {
                datafusion_common::exec_datafusion_err!("expected FixedSizeListArray")
            })?;
        let out_vals = out_fsl
            .values()
            .as_struct()
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int32Type>();
        assert_eq!(out_vals.value(0), 5);
        assert!(out_vals.is_null(1));
        assert_eq!(out_vals.value(2), 6);
        assert!(out_vals.is_null(3));
        Ok(())
    }

    #[test]
    fn aggregate_element_first_map_nullability() -> Result<()> {
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int64, true)),
            OffsetBuffer::from_lengths([1]),
            Arc::new(Int64Array::from(vec![Some(7)])),
            None,
        )?);
        let zero: ArrayRef = Arc::new(make_i64_map_array(&[vec![]], true)?);
        let non_null_map_field = Arc::new(Field::new("m", map_type(false, DataType::Int64), false));
        let merge_udf = stub_udf("elem_only_map", 1, non_null_map_field, |args| {
            let elems = args[0].as_primitive::<datafusion::arrow::datatypes::Int64Type>();
            let rows = (0..elems.len())
                .map(|i| vec![("k", Some(elems.value(i)))])
                .collect::<Vec<_>>();
            Ok(Arc::new(make_i64_map_array(&rows, false)?) as ArrayRef)
        });

        let elem_var = Expr::LambdaVariable(LambdaVariable::new("x".to_string(), None));
        let (field, out) = eval_aggregate(
            ArrayAggregate::new_element_first(),
            list,
            zero,
            &["x"],
            merge_udf.call(vec![elem_var]),
            "acc",
            None,
        )?;
        assert_eq!(field.data_type(), &map_type(true, DataType::Int64));
        let row0_s = out.as_map().value(0);
        assert_eq!(row0_s.column(0).as_string::<i32>().value(0), "k");
        assert_eq!(
            row0_s
                .column(1)
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(0),
            7
        );
        Ok(())
    }
}
