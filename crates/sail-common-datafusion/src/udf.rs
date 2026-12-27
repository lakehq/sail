// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion_common::config::ConfigOptions;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, internal_datafusion_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::type_coercion::functions::fields_with_udf;
use datafusion_expr::{
    ColumnarValue, Documentation, Expr, ExpressionPlacement, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, StructFieldMapping, Volatility,
};
use sail_common::impl_dyn_object_traits;
use sail_common::utils::object::DynObject;

use crate::array::record_batch::cast_array_positionally_recursively;
use crate::array::relabel::{can_relabel_zero_copy, relabel_array};
use crate::data_type::unwrap_dictionary_and_ree;
use crate::metadata::{
    TYPE_METADATA_KEYS, coerced_type_field, field_has_type_metadata, field_time_precision,
    field_with_time_precision, fields_have_same_logical_type,
};
use crate::type_coercion::binary_type_coercion::{comparison_coercion, try_type_union_resolution};

/// Trait for implementing UDF to map input stream to output stream.
pub trait StreamUDF: DynObject + Debug + Send + Sync {
    /// The name of the UDF.
    fn name(&self) -> &str;

    /// The schema of the output stream.
    fn output_schema(&self) -> SchemaRef;

    /// Invoke the UDF to map input stream to output stream.
    fn invoke(
        &self,
        input: SendableRecordBatchStream,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream>;

    /// Input columns required for a subset of the output, in original input order.
    fn required_input_columns(
        &self,
        _output_columns: &[usize],
        _input_columns: usize,
    ) -> Option<Vec<usize>> {
        None
    }

    /// Adapt to input pruning and identify the surviving original output columns.
    fn project_input(&self, _input_columns: &[usize]) -> Result<Option<StreamUDFProjection>> {
        Ok(None)
    }
}

pub struct StreamUDFProjection {
    pub udf: Arc<dyn StreamUDF>,
    pub output_columns: Vec<usize>,
}

impl_dyn_object_traits!(StreamUDF);

fn has_child_fields(dt: &DataType) -> bool {
    match dt {
        DataType::Dictionary(_, v) => has_child_fields(v.as_ref()),
        DataType::RunEndEncoded(_, _) => true,
        other => other.is_nested(),
    }
}

/// Relabels (zero-copy whenever physical storage matches) a [`ColumnarValue`] so nested child
/// [`Field`] metadata matches `target_type` (required by `RecordBatch::try_new`'s strict
/// `Field::PartialEq` verification).
pub fn relabel_columnar_to_type(
    value: ColumnarValue,
    target_type: &DataType,
) -> Result<ColumnarValue> {
    if !has_child_fields(target_type) || &value.data_type() == target_type {
        return Ok(value);
    }
    match value {
        ColumnarValue::Array(array) => {
            if can_relabel_zero_copy(array.data_type(), target_type) {
                relabel_array(&array, target_type).map(ColumnarValue::Array)
            } else {
                cast_array_positionally_recursively(&array, target_type).map(ColumnarValue::Array)
            }
        }
        ColumnarValue::Scalar(scalar) => {
            let array = scalar.to_array_of_size(1)?;
            let relabeled = if can_relabel_zero_copy(array.data_type(), target_type) {
                relabel_array(&array, target_type)?
            } else {
                cast_array_positionally_recursively(&array, target_type)?
            };
            ScalarValue::try_from_array(&relabeled, 0).map(ColumnarValue::Scalar)
        }
    }
}

/// Relationship between input argument fields and output logical-type metadata for targeted
/// upstream DataFusion scalar UDFs wrapped by [`MetadataPreservingScalarUdf`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MetadataShape {
    /// Output unifies logical-type metadata across all arguments (e.g. `greatest`, `least`).
    DirectAll,
    /// Output inherits logical-type metadata solely from argument 0 (e.g. `nullif`).
    DirectFirst,
    /// Output extracts the list element field of argument 0 (e.g. `array_element`).
    ListElemExtract,
    /// Output is a list preserving argument 0's element metadata
    /// (e.g. `array_distinct`, `array_slice`, `array_sort`).
    ListPreserveFirst,
    /// Output is a list merging argument 0's list element metadata with argument 1's element
    /// metadata (e.g. `array_append`, `array_remove_all`).
    ListAppendElem,
    /// Output is a list merging argument 0's element metadata with argument 1's list element
    /// metadata (e.g. `array_prepend`).
    ListPrependElem,
    /// Output wraps argument 0 in a list (e.g. `array_repeat`).
    ListWrapFirstElem,
    /// Output is a list merging all list arguments' element metadata
    /// (e.g. `array_union`, `array_except`, `array_concat`).
    ListMergeAll,
    /// Output flattens one list layer from argument 0 (e.g. `flatten`).
    FlattenList,
    /// Output is a list of argument 0's map key field (e.g. `map_keys`).
    MapKeys,
    /// Output is a list of argument 0's map value field (e.g. `map_values`).
    MapValues,
}

fn data_type_has_any_metadata(dt: &DataType) -> bool {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _)
        | DataType::RunEndEncoded(_, f) => field_has_any_metadata(f.as_ref()),
        DataType::Struct(fields) => fields.iter().any(|f| field_has_any_metadata(f.as_ref())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| field_has_any_metadata(f.as_ref())),
        DataType::Dictionary(_, v) => data_type_has_any_metadata(v.as_ref()),
        _ => false,
    }
}

fn field_has_any_metadata(field: &Field) -> bool {
    !field.metadata().is_empty() || data_type_has_any_metadata(field.data_type())
}

fn contains_time_type(dt: &DataType) -> bool {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Time32(_) | DataType::Time64(_) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => contains_time_type(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| contains_time_type(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| contains_time_type(f.data_type())),
        _ => false,
    }
}

fn list_elem_field(field: &Field) -> Option<&Field> {
    match unwrap_dictionary_and_ree(field.data_type()) {
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => Some(elem.as_ref()),
        _ => None,
    }
}

fn list_elem_type(dt: &DataType) -> Option<&DataType> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => Some(elem.data_type()),
        _ => None,
    }
}

fn replace_list_elem_type(list_dt: &DataType, new_elem_dt: DataType) -> DataType {
    let rebuild = |field: &FieldRef| {
        let src_p = field_time_precision(field.as_ref());
        let updated = field.as_ref().clone().with_data_type(new_elem_dt.clone());
        Arc::new(match src_p {
            Some(p) => field_with_time_precision(updated, p),
            None => updated,
        })
    };
    match list_dt {
        DataType::List(f) => DataType::List(rebuild(f)),
        DataType::LargeList(f) => DataType::LargeList(rebuild(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(rebuild(f), *n),
        DataType::ListView(f) => DataType::ListView(rebuild(f)),
        DataType::LargeListView(f) => DataType::LargeListView(rebuild(f)),
        other => other.clone(),
    }
}

fn map_entry_subfields(field: &Field) -> Option<(&Field, &Field)> {
    let DataType::Map(entries, _) = unwrap_dictionary_and_ree(field.data_type()) else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    Some((fields.first()?.as_ref(), fields.get(1)?.as_ref()))
}

fn apply_list_elem_sources(base: &Field, elem_sources: &[&Field]) -> Result<Field> {
    let rebuild_child = |child: &FieldRef| -> Result<FieldRef> {
        coerced_type_field(child, elem_sources).map(Arc::new)
    };
    let new_dt = match base.data_type() {
        DataType::List(child) => DataType::List(rebuild_child(child)?),
        DataType::LargeList(child) => DataType::LargeList(rebuild_child(child)?),
        DataType::FixedSizeList(child, size) => {
            DataType::FixedSizeList(rebuild_child(child)?, *size)
        }
        DataType::ListView(child) => DataType::ListView(rebuild_child(child)?),
        DataType::LargeListView(child) => DataType::LargeListView(rebuild_child(child)?),
        other => other.clone(),
    };
    Ok(base.clone().with_data_type(new_dt))
}

/// Call-site wrapper for selected upstream DataFusion scalar UDFs that do not propagate Sail's
/// logical-type [`Field`] metadata (`"SPARK::time::precision"`, `"sail:spark_interval"`, UUID,
/// UDT) or mixed `Time32`/`Time64` unit coercion.
///
/// Must **only** wrap functions that are never inspected via `.inner().is::<T>()` or
/// `.inner().downcast_ref::<T>()` in Sail or DataFusion optimizer rules.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MetadataPreservingScalarUdf {
    inner: Arc<ScalarUDF>,
    shape: MetadataShape,
    signature: Signature,
}

impl MetadataPreservingScalarUdf {
    pub fn new(inner: Arc<ScalarUDF>, shape: MetadataShape) -> Self {
        let volatility = inner.signature().volatility;
        Self {
            inner,
            shape,
            signature: Signature::user_defined(volatility),
        }
    }

    pub fn wrap(inner: Arc<ScalarUDF>, shape: MetadataShape) -> Arc<ScalarUDF> {
        if inner
            .inner()
            .downcast_ref::<MetadataPreservingScalarUdf>()
            .is_some_and(|existing| existing.shape == shape)
        {
            return inner;
        }
        Arc::new(ScalarUDF::new_from_impl(Self::new(inner, shape)))
    }

    pub fn inner_udf(&self) -> &Arc<ScalarUDF> {
        &self.inner
    }

    pub fn shape(&self) -> MetadataShape {
        self.shape
    }

    fn pre_promote_time_arg_types(&self, arg_types: &[DataType]) -> Vec<DataType> {
        if !arg_types.iter().any(contains_time_type) {
            return arg_types.to_vec();
        }
        match self.shape {
            MetadataShape::DirectAll => {
                let mut common: Option<DataType> = None;
                for dt in arg_types.iter().filter(|dt| !dt.is_null()) {
                    common = match common {
                        None => Some(dt.clone()),
                        Some(acc) => {
                            let Some(next) = comparison_coercion(&acc, dt) else {
                                return arg_types.to_vec();
                            };
                            Some(next)
                        }
                    };
                }
                match common {
                    Some(common_dt) => vec![common_dt; arg_types.len()],
                    None => arg_types.to_vec(),
                }
            }
            MetadataShape::DirectFirst => {
                if let [lhs, rhs] = arg_types
                    && !lhs.is_null()
                    && !rhs.is_null()
                    && let Some(common) = comparison_coercion(lhs, rhs)
                {
                    vec![common.clone(), common]
                } else {
                    arg_types.to_vec()
                }
            }
            MetadataShape::ListAppendElem => {
                let [list_dt, elem_dt] = arg_types else {
                    return arg_types.to_vec();
                };
                let candidates = match list_elem_type(list_dt) {
                    Some(le) => vec![le.clone(), elem_dt.clone()],
                    None if list_dt.is_null() => vec![elem_dt.clone()],
                    None => return arg_types.to_vec(),
                };
                let Ok(resolved) = try_type_union_resolution(&candidates) else {
                    return arg_types.to_vec();
                };
                let Some(common_elem) = resolved.into_iter().next() else {
                    return arg_types.to_vec();
                };
                let new_list = if list_dt.is_null() {
                    DataType::Null
                } else {
                    replace_list_elem_type(list_dt, common_elem.clone())
                };
                vec![new_list, common_elem]
            }
            MetadataShape::ListPrependElem => {
                let [elem_dt, list_dt] = arg_types else {
                    return arg_types.to_vec();
                };
                let candidates = match list_elem_type(list_dt) {
                    Some(le) => vec![elem_dt.clone(), le.clone()],
                    None if list_dt.is_null() => vec![elem_dt.clone()],
                    None => return arg_types.to_vec(),
                };
                let Ok(resolved) = try_type_union_resolution(&candidates) else {
                    return arg_types.to_vec();
                };
                let Some(common_elem) = resolved.into_iter().next() else {
                    return arg_types.to_vec();
                };
                let new_list = if list_dt.is_null() {
                    DataType::Null
                } else {
                    replace_list_elem_type(list_dt, common_elem.clone())
                };
                vec![common_elem, new_list]
            }
            MetadataShape::ListMergeAll => {
                let mut elem_candidates = Vec::with_capacity(arg_types.len());
                for dt in arg_types {
                    if dt.is_null() {
                        continue;
                    }
                    let Some(le) = list_elem_type(dt) else {
                        return arg_types.to_vec();
                    };
                    elem_candidates.push(le.clone());
                }
                if elem_candidates.is_empty() {
                    return arg_types.to_vec();
                }
                let Ok(resolved) = try_type_union_resolution(&elem_candidates) else {
                    return arg_types.to_vec();
                };
                let Some(common_elem) = resolved.into_iter().next() else {
                    return arg_types.to_vec();
                };
                arg_types
                    .iter()
                    .map(|dt| {
                        if dt.is_null() {
                            DataType::Null
                        } else {
                            replace_list_elem_type(dt, common_elem.clone())
                        }
                    })
                    .collect()
            }
            MetadataShape::ListElemExtract
            | MetadataShape::ListPreserveFirst
            | MetadataShape::ListWrapFirstElem
            | MetadataShape::FlattenList
            | MetadataShape::MapKeys
            | MetadataShape::MapValues => arg_types.to_vec(),
        }
    }

    fn resolve_return_field(&self, base: &Field, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let resolved = match self.shape {
            MetadataShape::DirectAll | MetadataShape::ListMergeAll => {
                let refs = arg_fields.iter().map(AsRef::as_ref).collect::<Vec<_>>();
                coerced_type_field(base, &refs)?
            }
            MetadataShape::DirectFirst | MetadataShape::ListPreserveFirst => {
                let refs = arg_fields
                    .first()
                    .map(AsRef::as_ref)
                    .into_iter()
                    .collect::<Vec<_>>();
                coerced_type_field(base, &refs)?
            }
            MetadataShape::ListElemExtract => {
                let refs = arg_fields
                    .first()
                    .and_then(|f| list_elem_field(f.as_ref()))
                    .into_iter()
                    .collect::<Vec<_>>();
                coerced_type_field(base, &refs)?
            }
            MetadataShape::ListAppendElem => {
                let mut elem_sources = Vec::with_capacity(2);
                if let Some(first) = arg_fields.first()
                    && let Some(le) = list_elem_field(first.as_ref())
                {
                    elem_sources.push(le);
                }
                if let Some(second) = arg_fields.get(1) {
                    elem_sources.push(second.as_ref());
                }
                apply_list_elem_sources(base, &elem_sources)?
            }
            MetadataShape::ListPrependElem => {
                let mut elem_sources = Vec::with_capacity(2);
                if let Some(first) = arg_fields.first() {
                    elem_sources.push(first.as_ref());
                }
                if let Some(second) = arg_fields.get(1)
                    && let Some(le) = list_elem_field(second.as_ref())
                {
                    elem_sources.push(le);
                }
                apply_list_elem_sources(base, &elem_sources)?
            }
            MetadataShape::ListWrapFirstElem => {
                let elem_sources = arg_fields
                    .first()
                    .map(AsRef::as_ref)
                    .into_iter()
                    .collect::<Vec<_>>();
                apply_list_elem_sources(base, &elem_sources)?
            }
            MetadataShape::FlattenList => {
                if let Some(first) = arg_fields.first() {
                    if let Some(outer_elem) = list_elem_field(first.as_ref())
                        && list_elem_field(outer_elem).is_some()
                    {
                        coerced_type_field(base, &[outer_elem])?
                    } else {
                        coerced_type_field(base, &[first.as_ref()])?
                    }
                } else {
                    base.clone()
                }
            }
            MetadataShape::MapKeys => {
                let elem_sources = arg_fields
                    .first()
                    .and_then(|f| map_entry_subfields(f.as_ref()).map(|(k, _)| k))
                    .into_iter()
                    .collect::<Vec<_>>();
                apply_list_elem_sources(base, &elem_sources)?
            }
            MetadataShape::MapValues => {
                let elem_sources = arg_fields
                    .first()
                    .and_then(|f| map_entry_subfields(f.as_ref()).map(|(_, v)| v))
                    .into_iter()
                    .collect::<Vec<_>>();
                apply_list_elem_sources(base, &elem_sources)?
            }
        };
        Ok(Arc::new(resolved))
    }
}

#[warn(clippy::missing_trait_methods)]
impl ScalarUDFImpl for MetadataPreservingScalarUdf {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.schema_name(args)
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let fields = arg_types
            .iter()
            .map(|dt| Arc::new(Field::new("arg", dt.clone(), true)))
            .collect::<Vec<_>>();
        let scalar_args = vec![None; fields.len()];
        Ok(self
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &fields,
                scalar_arguments: &scalar_args,
            })?
            .data_type()
            .clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let orig_types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let promoted_types = self.pre_promote_time_arg_types(&orig_types);
        let promoted_fields = args
            .arg_fields
            .iter()
            .zip(promoted_types)
            .map(|(f, dt)| Arc::new(f.as_ref().clone().with_data_type(dt)))
            .collect::<Vec<_>>();
        let coerced_for_inner =
            fields_with_udf(&promoted_fields, self.inner.as_ref()).unwrap_or(promoted_fields);
        let base = self.inner.return_field_from_args(ReturnFieldArgs {
            arg_fields: &coerced_for_inner,
            scalar_arguments: args.scalar_arguments,
        })?;
        self.resolve_return_field(base.as_ref(), args.arg_fields)
    }

    fn is_strict(&self) -> bool {
        self.inner.is_strict()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !has_child_fields(args.return_field.data_type()) {
            return self.inner.inner().invoke_with_args(args);
        }
        let return_field = Arc::clone(&args.return_field);
        let has_any_meta = field_has_any_metadata(return_field.as_ref())
            || args
                .arg_fields
                .iter()
                .any(|f| field_has_any_metadata(f.as_ref()));
        let result = if has_any_meta {
            let blank_scalars = vec![None; args.arg_fields.len()];
            let inner_return_field = self.inner.return_field_from_args(ReturnFieldArgs {
                arg_fields: &args.arg_fields,
                scalar_arguments: &blank_scalars,
            })?;
            self.inner.inner().invoke_with_args(ScalarFunctionArgs {
                args: args.args,
                arg_fields: args.arg_fields,
                number_rows: args.number_rows,
                return_field: inner_return_field,
                config_options: args.config_options,
            })?
        } else {
            self.inner.inner().invoke_with_args(args)?
        };
        relabel_columnar_to_type(result, return_field.data_type())
    }

    fn should_evaluate_const(&self, args: &[&ScalarValue]) -> bool {
        self.inner.inner().should_evaluate_const(args)
    }

    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        self.inner
            .inner()
            .with_updated_config(config)
            .map(|updated| ScalarUDF::new_from_impl(Self::new(Arc::new(updated), self.shape)))
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        use datafusion_expr::ExprSchemable as _;

        let arg_fields = args
            .iter()
            .map(|e| e.to_field(info.schema()).map(|(_, f)| f))
            .collect::<Result<Vec<_>>>();
        match self.inner.simplify(args.clone(), info)? {
            ExprSimplifyResult::Original(orig) => Ok(ExprSimplifyResult::Original(orig)),
            ExprSimplifyResult::Simplified(simplified) => {
                if let Ok(arg_fields) = arg_fields {
                    let blank_scalars = vec![None; arg_fields.len()];
                    if let Ok(expected_field) = self.return_field_from_args(ReturnFieldArgs {
                        arg_fields: &arg_fields,
                        scalar_arguments: &blank_scalars,
                    }) && let Ok((_, simplified_field)) = simplified.to_field(info.schema())
                        && !fields_have_same_logical_type(
                            simplified_field.as_ref(),
                            expected_field.as_ref(),
                        )
                    {
                        return Ok(ExprSimplifyResult::Original(args));
                    }
                }
                Ok(ExprSimplifyResult::Simplified(simplified))
            }
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        self.inner.inner().preimage(args, lit_expr, info)
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.inner.conditional_arguments(args)
    }

    fn short_circuits(&self) -> bool {
        self.inner.short_circuits()
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        self.inner.evaluate_bounds(input)
    }

    fn propagate_constraints(
        &self,
        interval: &Interval,
        inputs: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        self.inner.propagate_constraints(interval, inputs)
    }

    fn struct_field_mapping(
        &self,
        literal_args: &[Option<ScalarValue>],
    ) -> Option<StructFieldMapping> {
        self.inner.inner().struct_field_mapping(literal_args)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.output_ordering(inputs)
    }

    fn supports_range_key_locality_analysis(
        &self,
        argument_types: &[DataType],
        literal_arguments: &[Option<&ScalarValue>],
    ) -> bool {
        self.inner
            .inner()
            .supports_range_key_locality_analysis(argument_types, literal_arguments)
    }

    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.preserves_lex_ordering(inputs)
    }

    fn strictly_order_preserving(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.strictly_order_preserving(inputs)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let promoted = self.pre_promote_time_arg_types(arg_types);
        let promoted_fields = promoted
            .iter()
            .map(|dt| Arc::new(Field::new("arg", dt.clone(), true)))
            .collect::<Vec<_>>();
        let inner_coerced = fields_with_udf(&promoted_fields, self.inner.as_ref())?;
        let orig_fields = arg_types
            .iter()
            .map(|dt| Field::new("arg", dt.clone(), true))
            .collect::<Vec<_>>();

        let has_any_nested_meta =
            orig_fields.iter().any(field_has_type_metadata) || promoted != arg_types;
        if !has_any_nested_meta {
            return Ok(inner_coerced
                .into_iter()
                .map(|f| f.data_type().clone())
                .collect());
        }

        // Preserve nested logical-type metadata on coerced container types so DataFusion's
        // `TypeCoercion` does not insert metadata-stripping `Expr::Cast` wrappers.
        let mut out = Vec::with_capacity(inner_coerced.len());
        match self.shape {
            MetadataShape::DirectAll | MetadataShape::ListMergeAll => {
                let all_refs = orig_fields.iter().collect::<Vec<_>>();
                for coerced in &inner_coerced {
                    if coerced.data_type().is_null() {
                        out.push(DataType::Null);
                    } else {
                        out.push(
                            coerced_type_field(coerced.as_ref(), &all_refs)?
                                .data_type()
                                .clone(),
                        );
                    }
                }
            }
            MetadataShape::ListAppendElem
                if inner_coerced
                    .get(1)
                    .is_some_and(|f| f.data_type().is_nested()) =>
            {
                let mut elem_sources = Vec::with_capacity(2);
                if let Some(first) = orig_fields.first()
                    && let Some(le) = list_elem_field(first)
                {
                    elem_sources.push(le);
                }
                if let Some(second) = orig_fields.get(1) {
                    elem_sources.push(second);
                }
                if let Some(first_coerced) = inner_coerced.first() {
                    if first_coerced.data_type().is_null() {
                        out.push(DataType::Null);
                    } else {
                        out.push(
                            apply_list_elem_sources(first_coerced.as_ref(), &elem_sources)?
                                .data_type()
                                .clone(),
                        );
                    }
                }
                if let Some(second_coerced) = inner_coerced.get(1) {
                    out.push(
                        coerced_type_field(second_coerced.as_ref(), &elem_sources)?
                            .data_type()
                            .clone(),
                    );
                }
            }
            MetadataShape::ListPrependElem
                if inner_coerced
                    .first()
                    .is_some_and(|f| f.data_type().is_nested()) =>
            {
                let mut elem_sources = Vec::with_capacity(2);
                if let Some(first) = orig_fields.first() {
                    elem_sources.push(first);
                }
                if let Some(second) = orig_fields.get(1)
                    && let Some(le) = list_elem_field(second)
                {
                    elem_sources.push(le);
                }
                if let Some(first_coerced) = inner_coerced.first() {
                    out.push(
                        coerced_type_field(first_coerced.as_ref(), &elem_sources)?
                            .data_type()
                            .clone(),
                    );
                }
                if let Some(second_coerced) = inner_coerced.get(1) {
                    if second_coerced.data_type().is_null() {
                        out.push(DataType::Null);
                    } else {
                        out.push(
                            apply_list_elem_sources(second_coerced.as_ref(), &elem_sources)?
                                .data_type()
                                .clone(),
                        );
                    }
                }
            }
            MetadataShape::DirectFirst
            | MetadataShape::ListAppendElem
            | MetadataShape::ListPrependElem
            | MetadataShape::ListElemExtract
            | MetadataShape::ListPreserveFirst
            | MetadataShape::ListWrapFirstElem
            | MetadataShape::FlattenList
            | MetadataShape::MapKeys
            | MetadataShape::MapValues => {
                for (coerced, orig) in inner_coerced.iter().zip(orig_fields.iter()) {
                    if coerced.data_type().is_null() {
                        out.push(DataType::Null);
                    } else {
                        out.push(
                            coerced_type_field(coerced.as_ref(), &[orig])?
                                .data_type()
                                .clone(),
                        );
                    }
                }
            }
        }
        Ok(out)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn placement(&self, args: &[ExpressionPlacement]) -> ExpressionPlacement {
        self.inner.placement(args)
    }
}

/// Zero-copy passthrough UDF that attaches top-level logical-type [`Field`] metadata (such as
/// `"SPARK::time::precision"`, `"sail:spark_interval"`, UUID, or UDT) to expressions like
/// [`Expr::Case`] whose `ExprSchemable::to_field` drops top-level metadata while computing
/// `nullable` dynamically from `arg_fields[0].is_nullable()`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct PreserveTypeMetadataUdf {
    metadata: BTreeMap<String, String>,
    signature: Signature,
}

impl PreserveTypeMetadataUdf {
    pub const NAME: &'static str = "spark_preserve_type_metadata";

    pub fn new(metadata: BTreeMap<String, String>) -> Self {
        let filtered = metadata
            .into_iter()
            .filter(|(k, _)| TYPE_METADATA_KEYS.contains(&k.as_str()))
            .collect();
        Self {
            metadata: filtered,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }
}

impl ScalarUDFImpl for PreserveTypeMetadataUdf {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [arg_type] = take_function_args(self.name(), arg_types)?;
        Ok(arg_type.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [arg_field] = take_function_args(self.name(), args.arg_fields)?;
        let mut combined: HashMap<String, String> = arg_field
            .metadata()
            .iter()
            .filter(|(k, _)| !TYPE_METADATA_KEYS.contains(&k.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (k, v) in &self.metadata {
            combined.insert(k.clone(), v.clone());
        }
        let mut field = Field::new(
            self.name(),
            arg_field.data_type().clone(),
            arg_field.is_nullable(),
        );
        if !combined.is_empty() {
            field = field.with_metadata(combined);
        }
        Ok(Arc::new(field))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            return internal_err!(
                "{} expects 1 argument, got {}",
                self.name(),
                args.args.len()
            );
        }
        let value = args
            .args
            .into_iter()
            .next()
            .ok_or_else(|| internal_datafusion_err!("missing argument"))?;
        relabel_columnar_to_type(value, args.return_field.data_type())
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        if let [iv] = input {
            Ok((*iv).clone())
        } else {
            Interval::make_unbounded(&DataType::Null)
        }
    }

    fn preserves_lex_ordering(&self, _inputs: &[ExprProperties]) -> Result<bool> {
        Ok(true)
    }

    fn strictly_order_preserving(&self, _inputs: &[ExprProperties]) -> Result<bool> {
        Ok(true)
    }
}

/// Wraps `expr` (typically an [`Expr::Case`]) in [`PreserveTypeMetadataUdf`] iff merging
/// `branch_fields` against `common_type` yields non-empty top-level [`TYPE_METADATA_KEYS`] that
/// `Expr::Case::to_field` would otherwise drop.
pub fn maybe_preserve_top_level_type_metadata(
    expr: Expr,
    branch_fields: &[FieldRef],
    common_type: &DataType,
) -> Result<Expr> {
    if let Expr::ScalarFunction(ref sf) = expr
        && sf.func.inner().is::<PreserveTypeMetadataUdf>()
    {
        return Ok(expr);
    }
    let refs = branch_fields.iter().map(AsRef::as_ref).collect::<Vec<_>>();
    let merged = coerced_type_field(&Field::new("", common_type.clone(), true), &refs)?;
    let top_meta: BTreeMap<String, String> = merged
        .metadata()
        .iter()
        .filter(|(k, _)| TYPE_METADATA_KEYS.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if top_meta.is_empty() {
        Ok(expr)
    } else {
        Ok(ScalarUDF::new_from_impl(PreserveTypeMetadataUdf::new(top_meta)).call(vec![expr]))
    }
}

/// Transient compile-time barrier UDF that prevents premature reordering, equijoin key
/// extraction, scan/join pushdown, and common-subexpression hoisting of guarded fallible
/// predicates before `PostFilterPushdown` unwraps it and lowers remaining compound `AND`/`OR`
/// predicates to Spark 3-valued-logic (`SPARK-60315`) `CaseExpr` trees.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SailBarrier {
    order: u32,
    signature: Signature,
}

impl SailBarrier {
    pub const NAME: &'static str = "__sail_barrier";

    pub fn new(order: u32) -> Self {
        Self {
            order,
            signature: Signature::any(1, Volatility::Volatile),
        }
    }

    pub fn order(&self) -> u32 {
        self.order
    }
}

impl ScalarUDFImpl for SailBarrier {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [arg_type] = take_function_args(self.name(), arg_types)?;
        Ok(arg_type.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [arg_field] = take_function_args(self.name(), args.arg_fields)?;
        Ok(Arc::clone(arg_field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            return internal_err!(
                "{} expects 1 argument, got {}",
                self.name(),
                args.args.len()
            );
        }
        args.args
            .into_iter()
            .next()
            .ok_or_else(|| internal_datafusion_err!("missing argument"))
    }

    fn short_circuits(&self) -> bool {
        true
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        Some((Vec::new(), args.iter().collect()))
    }
}

/// Wraps `expr` in [`SailBarrier`] with sequence number `order` (idempotent if already wrapped).
pub fn wrap_sail_barrier(expr: Expr, order: u32) -> Expr {
    if let Expr::ScalarFunction(ref sf) = expr
        && sf.func.inner().is::<SailBarrier>()
    {
        return expr;
    }
    ScalarUDF::new_from_impl(SailBarrier::new(order)).call(vec![expr])
}

/// Returns `Some(order)` if `expr` is directly wrapped in [`SailBarrier`].
pub fn sail_barrier_order_logical(expr: &Expr) -> Option<u32> {
    match expr {
        Expr::ScalarFunction(sf) => sf
            .func
            .inner()
            .downcast_ref::<SailBarrier>()
            .map(SailBarrier::order),
        Expr::Alias(alias) => sail_barrier_order_logical(&alias.expr),
        _ => None,
    }
}

/// Returns `true` if `expr` contains a [`SailBarrier`] at any depth.
pub fn contains_sail_barrier_logical(expr: &Expr) -> bool {
    use datafusion_common::tree_node::TreeNode as _;

    expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::ScalarFunction(sf) if sf.func.inner().is::<SailBarrier>()
        ))
    })
    .unwrap_or(false)
}

/// Strips all [`SailBarrier`] wrappers inside a logical [`Expr`].
pub fn strip_sail_barriers_logical(
    expr: Expr,
) -> Result<datafusion_common::tree_node::Transformed<Expr>> {
    use datafusion_common::tree_node::{Transformed, TreeNode as _};

    expr.transform_up(|node| match node {
        Expr::ScalarFunction(mut sf) if sf.func.inner().is::<SailBarrier>() => {
            if let Some(inner) = sf.args.drain(..).next() {
                Ok(Transformed::yes(inner))
            } else {
                Ok(Transformed::no(Expr::ScalarFunction(sf)))
            }
        }
        other => Ok(Transformed::no(other)),
    })
}

/// Returns `Some(order)` if physical `expr` is directly wrapped in [`SailBarrier`].
pub fn sail_barrier_order_physical(
    expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
) -> Option<u32> {
    let sf = expr.downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>()?;
    sf.fun()
        .inner()
        .downcast_ref::<SailBarrier>()
        .map(SailBarrier::order)
}

/// Returns `true` if physical `expr` contains a [`SailBarrier`] at any depth.
pub fn contains_sail_barrier_physical(
    expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
) -> bool {
    use datafusion_common::tree_node::TreeNode as _;

    expr.exists(|node| {
        Ok(node
            .downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>()
            .is_some_and(|sf| sf.fun().inner().is::<SailBarrier>()))
    })
    .unwrap_or(false)
}

/// Strips all [`SailBarrier`] wrappers inside a physical [`datafusion::physical_expr::PhysicalExpr`].
pub fn strip_sail_barriers_physical(
    expr: Arc<dyn datafusion::physical_expr::PhysicalExpr>,
) -> Result<
    datafusion_common::tree_node::Transformed<Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
> {
    use datafusion_common::tree_node::{Transformed, TreeNode as _};

    expr.transform_up(|node| {
        if let Some(sf) = node.downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>()
            && sf.fun().inner().is::<SailBarrier>()
            && let Some(inner) = sf.args().first()
        {
            return Ok(Transformed::yes(Arc::clone(inner)));
        }
        Ok(Transformed::no(node))
    })
}
