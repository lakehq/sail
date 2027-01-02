// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, BooleanBufferBuilder, DictionaryArray, FixedSizeListArray,
    GenericListArray, GenericListViewArray, LargeListArray, ListArray, MapArray, OffsetSizeTrait,
    PrimitiveArray, StructArray, UnionArray, downcast_dictionary_array, downcast_integer_array,
    make_array, new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options, concat, take};
use datafusion::arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, ArrowPrimitiveType, DataType, Field, Fields,
    Int16Type, Int32Type, Int64Type, RunEndIndexType, Schema, SchemaRef, UnionFields, UnionMode,
};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::parquet::arrow::{PARQUET_FIELD_ID_META_KEY, RowNumber};
use datafusion::physical_expr::expressions::{self, CastExpr, Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, PhysicalExprRef, ScalarFunctionExpr};
use datafusion::physical_expr_adapter::{PhysicalExprAdapter, PhysicalExprAdapterFactory};
use datafusion::physical_plan::ColumnarValue;
use datafusion_common::format::DEFAULT_CAST_OPTIONS;
use parquet_variant_compute::{VariantArray, unshred_variant};

use crate::array::record_batch::cast_array_recursively;
use crate::parquet_schema::{
    cast_parquet_integer, fixed_decimal_byte_width, fixed_decimal_bytes, is_parquet_integer_target,
    parquet_integer_cast_wraps, parquet_temporal_storage_cast, parquet_unscaled_integer,
    validate_parquet_field,
};
use crate::time_truncate::{field_needs_time_truncation, truncate_array_time_to_field};
use crate::variant::{is_binary_variant_field, is_variant_arrow_field, is_variant_storage_type};

pub const FIELD_DEFAULT_METADATA_KEY: &str = "sail.schema_evolution.default";
pub const FIELD_ALIASES_METADATA_KEY: &str = "sail.schema_evolution.aliases";
/// Opt-in metadata key for matching an unmapped target field (one without a field ID)
/// by exact physical column name in [`StructFieldMatching::FieldId`] mode regardless of
/// whether the physical Parquet field carries a `PARQUET:field_id`.
pub const FIELD_PHYSICAL_NAME_METADATA_KEY: &str = "sail.schema_evolution.physical_name";

/// Preserve the Arrow type and value of a missing-field default across plan serialization.
pub fn encode_field_default(value: &ScalarValue) -> Result<String> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        value.data_type(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![value.to_array_of_size(1)?])?;
    let mut bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut bytes, &schema)?;
        writer.write(&batch)?;
        writer.finish()?;
    }
    serde_json::to_string(&bytes).map_err(|error| DataFusionError::External(Box::new(error)))
}

pub fn field_default_array(field: &Field, rows: usize) -> Result<Option<ArrayRef>> {
    let Some(encoded) = field.metadata().get(FIELD_DEFAULT_METADATA_KEY) else {
        return Ok(None);
    };
    let value = decode_field_default_array(encoded)?;
    let value = cast_array_with_schema_evolution(
        &value,
        field,
        &DEFAULT_CAST_OPTIONS,
        StructFieldMatching::Name,
    )?;
    let indices = datafusion::arrow::array::UInt32Array::from(vec![0; rows]);
    Ok(Some(take_for_schema_evolution(&value, &indices)?))
}

fn decode_field_default_array(encoded: &str) -> Result<ArrayRef> {
    let bytes: Vec<u8> = serde_json::from_str(encoded)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let mut reader = StreamReader::try_new(Cursor::new(bytes), None)?;
    let batch = reader
        .next()
        .transpose()?
        .ok_or_else(|| exec_datafusion_err!("Missing encoded field default"))?;
    if batch.num_rows() != 1 || batch.num_columns() != 1 || reader.next().is_some() {
        return exec_err!("Invalid encoded field default");
    }
    Ok(batch.column(0).clone())
}

pub fn decode_field_default(encoded: &str) -> Result<ScalarValue> {
    default_array_to_scalar(decode_field_default_array(encoded)?)
}

pub fn field_default(field: &Field) -> Result<Option<ScalarValue>> {
    let Some(value) = field_default_array(field, 1)? else {
        return Ok(None);
    };
    default_array_to_scalar(value).map(Some)
}

fn default_array_to_scalar(value: ArrayRef) -> Result<ScalarValue> {
    // ScalarValue::try_from_array reconstructs list fields without their metadata.
    let scalar = match value.data_type() {
        DataType::List(_) => ScalarValue::List(Arc::new(
            value
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| exec_datafusion_err!("Expected list default"))?
                .clone(),
        )),
        DataType::LargeList(_) => ScalarValue::LargeList(Arc::new(
            value
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| exec_datafusion_err!("Expected large-list default"))?
                .clone(),
        )),
        DataType::FixedSizeList(_, _) => ScalarValue::FixedSizeList(Arc::new(
            value
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| exec_datafusion_err!("Expected fixed-list default"))?
                .clone(),
        )),
        _ => ScalarValue::try_from_array(&value, 0)?,
    };
    Ok(scalar)
}

/// A typed missing-field default whose nested field metadata survives constant folding.
#[derive(Debug, Clone)]
pub struct SchemaEvolutionDefaultExpr {
    field: Arc<Field>,
    value: ArrayRef,
}

impl SchemaEvolutionDefaultExpr {
    pub fn try_new(field: Arc<Field>) -> Result<Self> {
        let value = field_default_array(&field, 1)?
            .ok_or_else(|| exec_datafusion_err!("Missing default for '{}'", field.name()))?;
        Ok(Self { field, value })
    }
    pub fn field(&self) -> &Arc<Field> {
        &self.field
    }
}

impl PartialEq for SchemaEvolutionDefaultExpr {
    fn eq(&self, other: &Self) -> bool {
        self.field == other.field
    }
}
impl Eq for SchemaEvolutionDefaultExpr {}
impl std::hash::Hash for SchemaEvolutionDefaultExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.field.hash(state);
    }
}
impl std::fmt::Display for SchemaEvolutionDefaultExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SCHEMA_EVOLUTION_DEFAULT({})", self.field.name())
    }
}
impl PhysicalExpr for SchemaEvolutionDefaultExpr {
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
    fn data_type(&self, _input: &Schema) -> Result<DataType> {
        Ok(self.field.data_type().clone())
    }
    fn nullable(&self, _input: &Schema) -> Result<bool> {
        Ok(self.field.is_nullable())
    }
    fn return_field(&self, _input: &Schema) -> Result<Arc<Field>> {
        Ok(self.field.clone())
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if !children.is_empty() {
            return exec_err!("SchemaEvolutionDefaultExpr has no children");
        }
        Ok(self)
    }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let indices = datafusion::arrow::array::UInt32Array::from(vec![0; batch.num_rows()]);
        Ok(ColumnarValue::Array(take_for_schema_evolution(
            &self.value,
            &indices,
        )?))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum StructFieldMatching {
    #[default]
    Name,
    CaseInsensitiveName,
    PhysicalName,
    FieldId,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum SchemaEvolutionCastMode {
    #[default]
    Strict,
    RelaxedTimezone,
    Parquet,
}

#[derive(Debug)]
pub struct SchemaEvolutionPhysicalExprAdapterFactory {}

impl PhysicalExprAdapterFactory for SchemaEvolutionPhysicalExprAdapterFactory {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> Result<Arc<dyn PhysicalExprAdapter>> {
        create_schema_evolution_adapter(
            logical_file_schema,
            physical_file_schema,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )
    }
}

#[derive(Debug)]
pub struct SchemaEvolutionPhysicalExprAdapterFactoryWithMatching {
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
}

impl SchemaEvolutionPhysicalExprAdapterFactoryWithMatching {
    pub fn with_cast_mode(
        matching: StructFieldMatching,
        cast_mode: SchemaEvolutionCastMode,
    ) -> Self {
        Self {
            matching,
            cast_mode,
        }
    }

    pub fn new(matching: StructFieldMatching) -> Self {
        Self {
            matching,
            cast_mode: SchemaEvolutionCastMode::Strict,
        }
    }

    pub fn new_relaxed_timezone(matching: StructFieldMatching) -> Self {
        Self {
            matching,
            cast_mode: SchemaEvolutionCastMode::RelaxedTimezone,
        }
    }
}

impl PhysicalExprAdapterFactory for SchemaEvolutionPhysicalExprAdapterFactoryWithMatching {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> Result<Arc<dyn PhysicalExprAdapter>> {
        create_schema_evolution_adapter(
            logical_file_schema,
            physical_file_schema,
            self.matching,
            self.cast_mode,
        )
    }
}

fn create_schema_evolution_adapter(
    logical_file_schema: SchemaRef,
    physical_file_schema: SchemaRef,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<Arc<dyn PhysicalExprAdapter>> {
    let column_mapping = create_column_mapping(
        &logical_file_schema,
        &physical_file_schema,
        matching,
        cast_mode,
    )?;

    Ok(Arc::new(SchemaEvolutionPhysicalExprAdapter {
        logical_file_schema,
        physical_file_schema,
        column_mapping,
        matching,
        cast_mode,
    }))
}

#[derive(Debug, Clone)]
enum ColumnMapping {
    Physical(usize),
    Missing(Option<ScalarValue>),
    Ambiguous(Arc<DataFusionError>),
}

fn create_column_mapping(
    logical_schema: &Schema,
    physical_schema: &Schema,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<Vec<ColumnMapping>> {
    let mut column_mapping = Vec::with_capacity(logical_schema.fields().len());

    for logical_field in logical_schema.fields() {
        // Reader-generated positions have no Delta physical name or field ID.
        // Match their typed virtual fields before applying persisted-column rules.
        let physical_field = if logical_field.try_extension_type::<RowNumber>().is_ok() {
            physical_schema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, field)| {
                    field.name() == logical_field.name()
                        && field.try_extension_type::<RowNumber>().is_ok()
                })
        } else {
            match find_matching_struct_field(physical_schema.fields(), logical_field, matching) {
                Ok(field) => field,
                Err(error)
                    if cast_mode == SchemaEvolutionCastMode::Parquet
                        && matching == StructFieldMatching::CaseInsensitiveName =>
                {
                    // Spark resolves case-insensitive Parquet names only for requested fields.
                    column_mapping.push(ColumnMapping::Ambiguous(Arc::new(error)));
                    continue;
                }
                Err(error) => return Err(error),
            }
        };
        match physical_field {
            Some((physical_index, _)) => {
                column_mapping.push(ColumnMapping::Physical(physical_index))
            }
            None => {
                let default_value = if let Some(value) = field_default(logical_field)? {
                    Some(value)
                } else if logical_field.is_nullable() {
                    Some(
                        ScalarValue::try_from(logical_field.data_type())
                            .unwrap_or(ScalarValue::Null),
                    )
                } else if matching == StructFieldMatching::FieldId {
                    None
                } else {
                    Some(
                        ScalarValue::new_zero(logical_field.data_type())
                            .unwrap_or(ScalarValue::Null),
                    )
                };
                column_mapping.push(ColumnMapping::Missing(default_value));
            }
        }
    }

    Ok(column_mapping)
}

#[derive(Debug, Clone)]
struct SchemaEvolutionPhysicalExprAdapter {
    logical_file_schema: SchemaRef,
    physical_file_schema: SchemaRef,
    column_mapping: Vec<ColumnMapping>,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
}

impl PhysicalExprAdapter for SchemaEvolutionPhysicalExprAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        let rewriter = SchemaEvolutionPhysicalExprRewriter {
            logical_file_schema: &self.logical_file_schema,
            physical_file_schema: &self.physical_file_schema,
            column_mapping: &self.column_mapping,
            matching: self.matching,
            cast_mode: self.cast_mode,
        };
        // Resolve field projections before adapting columns, since a schema
        // evolution cast can hide the original column from the Parquet reader.
        expr.transform_down_up(
            |expr| {
                if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>()
                    && (function.name() == "array_struct_field"
                        || (self.cast_mode == SchemaEvolutionCastMode::Parquet
                            && function.fun().inner().is::<GetFieldFunc>()))
                    && let Some(value) =
                        rewriter.project_parquet_access(&expr, function.return_type())?
                {
                    return Ok(Transformed::new(value, true, TreeNodeRecursion::Jump));
                }
                Ok(Transformed::no(expr))
            },
            |expr| rewriter.rewrite_expr(expr),
        )
        .data()
    }
}

struct SchemaEvolutionPhysicalExprRewriter<'a> {
    logical_file_schema: &'a Schema,
    physical_file_schema: &'a Schema,
    column_mapping: &'a [ColumnMapping],
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
}

impl<'a> SchemaEvolutionPhysicalExprRewriter<'a> {
    /// Push the requested result type through each accessor to the file column. Each
    /// enclosing struct or collection then casts only the children needed by the result.
    fn project_parquet_access(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        requested: &DataType,
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        // Delta ID scans strip internal field aliases before returning the
        // logical column. Keep those aliases on the input side of the cast
        // so that the file adapter can still resolve the projected field.
        if let Some(cast) = expr.downcast_ref::<SchemaEvolutionCastColumnExpr>()
            && cast.matching == StructFieldMatching::Name
            && cast.cast_mode == SchemaEvolutionCastMode::Strict
            && is_pure_name_structural_narrowing(&cast.input_field, &cast.target_field)
        {
            let target = cast
                .target_field
                .as_ref()
                .clone()
                .with_data_type(requested.clone());
            let Some(input) = physical_projection(&cast.input_field, &target, cast.matching)?
            else {
                return Ok(None);
            };
            let Some(value) = self.project_parquet_access(&cast.expr, input.data_type())? else {
                return Ok(None);
            };
            return Ok(Some(Arc::new(SchemaEvolutionCastColumnExpr {
                expr: value,
                input_field: input,
                target_field: Arc::new(target),
                ..cast.clone()
            })));
        }
        // A scan projection may already carry a pruning cast for files
        // whose schema needs no adaptation. Rebind only an exact subset of
        // the logical column, never a cast that changes a value or field.
        if let Some(cast) = expr.downcast_ref::<CastExpr>()
            && let Some(column) = cast.expr().downcast_ref::<Column>()
            && cast.cast_type() == requested
            && let Ok(index) = self.logical_file_schema.index_of(column.name())
            && physical_projection(
                &self.logical_file_schema.fields()[index],
                cast.target_field(),
                StructFieldMatching::Name,
            )?
            .is_some_and(|field| field.data_type() == requested)
        {
            return self.project_parquet_path(column, &[], expr, requested);
        }
        if let Some(column) = expr.downcast_ref::<Column>() {
            return self.project_parquet_path(column, &[], expr, requested);
        }
        if self.cast_mode == SchemaEvolutionCastMode::Parquet {
            let mut path = Vec::new();
            if let Some(column) = parquet_struct_access(expr, &mut path) {
                return self.project_parquet_path(column, &path, expr, requested);
            }
        } else if !expr.downcast_ref::<ScalarFunctionExpr>().is_some_and(|f| {
            f.name() == "array_struct_field" || f.fun().inner().is::<GetFieldFunc>()
        }) {
            return Ok(None);
        }
        if let Some(case) = expr.downcast_ref::<expressions::CaseExpr>()
            && case.expr().is_none()
            && let [(condition, error)] = case.when_then_expr()
            && let Some(element) = case
                .else_expr()
                .and_then(|e| e.downcast_ref::<ScalarFunctionExpr>())
            && element.name() == "spark_array_element"
        {
            let fallback = if let Some(cast) = error.downcast_ref::<CastExpr>()
                && cast
                    .expr()
                    .downcast_ref::<ScalarFunctionExpr>()
                    .is_some_and(|f| f.name() == "raise_error")
            {
                Arc::clone(cast.expr())
            } else if error
                .downcast_ref::<Literal>()
                .is_some_and(|lit| lit.value().is_null())
            {
                Arc::new(Literal::new(ScalarValue::Null))
            } else {
                return Ok(None);
            };
            return self.project_parquet_element(element, requested, Some((condition, &fallback)));
        }
        let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>() else {
            return Ok(None);
        };
        if matches!(
            function.name(),
            "spark_array_element" | "spark_map_element" | "array_element"
        ) {
            return self.project_parquet_element(function, requested, None);
        }
        let Some((root, names)) = function.args().split_first() else {
            return Ok(None);
        };
        let field = root.return_field(self.logical_file_schema)?;
        let narrow = match function.name() {
            // These functions reorder or slice the list without inspecting its elements.
            "spark_reverse" | "shuffle" | "array_slice"
                if matches!(
                    requested,
                    DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
                ) && names.iter().all(|arg| arg.is::<Literal>()) =>
            {
                Some(requested.clone())
            }
            "array_struct_field" | "map_keys" | "spark_map_keys" | "map_values" | "map_extract" => {
                let item = match requested {
                    DataType::List(item)
                    | DataType::LargeList(item)
                    | DataType::FixedSizeList(item, _) => item,
                    _ => return Ok(None),
                };
                match (function.name(), names) {
                    ("array_struct_field", [name]) => {
                        let Some(name) = literal_field_name(name) else {
                            return Ok(None);
                        };
                        narrow_parquet_collection(field.data_type(), &[name], item.data_type())
                    }
                    ("map_values" | "map_keys" | "spark_map_keys", []) => narrow_parquet_map(
                        field.data_type(),
                        matches!(function.name(), "map_keys" | "spark_map_keys"),
                        item.data_type(),
                    ),
                    ("map_extract", [key]) if key.is::<Literal>() => {
                        narrow_parquet_map(field.data_type(), false, item.data_type())
                    }
                    _ => return Ok(None),
                }
            }
            _ if ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref()).is_some() => {
                let Some(path) = names
                    .iter()
                    .map(literal_field_name)
                    .collect::<Option<Vec<_>>>()
                else {
                    return Ok(None);
                };
                narrow_parquet_struct(field.data_type(), &path, requested)
            }
            _ => return Ok(None),
        };
        let Some(narrow) = narrow else {
            return Ok(None);
        };
        let Some(value) = self.project_parquet_access(root, &narrow)? else {
            return Ok(None);
        };
        let args = std::iter::once(value)
            .chain(names.iter().cloned())
            .collect();
        Ok(Some(Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(function.fun().clone()),
            args,
            self.physical_file_schema,
            Arc::new(function.config_options().clone()),
        )?)))
    }

    fn project_parquet_element(
        &self,
        element: &ScalarFunctionExpr,
        requested: &DataType,
        bounds_check: Option<(&PhysicalExprRef, &PhysicalExprRef)>,
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        let [collection, key] = element.args() else {
            return Ok(None);
        };
        if !key.is::<Literal>() {
            return Ok(None);
        }
        let ty = collection.data_type(self.logical_file_schema)?;
        let Some(narrow) = narrow_parquet_collection(&ty, &[], requested) else {
            return Ok(None);
        };
        let Some(value) = self.project_parquet_access(collection, &narrow)? else {
            return Ok(None);
        };
        let lookup: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(element.fun().clone()),
            vec![Arc::clone(&value), Arc::clone(key)],
            self.physical_file_schema,
            Arc::new(element.config_options().clone()),
        )?);
        let Some((condition, error)) = bounds_check else {
            return Ok(Some(lookup));
        };
        // The ANSI bounds check uses the same collection for null checks, length and
        // the error message. Use the projected collection consistently in all branches.
        let rewrite = |branch: &Arc<dyn PhysicalExpr>| {
            Arc::clone(branch)
                .transform_down(|expr| {
                    if (expr.is::<expressions::IsNotNullExpr>()
                        || expr
                            .downcast_ref::<ScalarFunctionExpr>()
                            .is_some_and(|f| f.name() == "array_length"))
                        && let [arg] = expr.children().as_slice()
                        && *arg == collection
                    {
                        return Ok(Transformed::new(
                            expr.with_new_children(vec![Arc::clone(&value)])?,
                            true,
                            TreeNodeRecursion::Jump,
                        ));
                    }
                    if let Some(column) = expr.downcast_ref::<Column>() {
                        let mut rewritten = self.rewrite_column(Arc::clone(&expr), column)?;
                        rewritten.tnr = TreeNodeRecursion::Jump;
                        return Ok(rewritten);
                    }
                    Ok(Transformed::no(expr))
                })
                .data()
        };
        let error = Arc::new(CastExpr::new(rewrite(error)?, requested.clone(), None));
        Ok(Some(Arc::new(expressions::CaseExpr::try_new(
            None,
            vec![(rewrite(condition)?, error)],
            Some(lookup),
        )?)))
    }

    /// Resolve a struct path using the decoder field names before casting its result.
    fn project_parquet_path(
        &self,
        column: &Column,
        path: &[&str],
        expr: &Arc<dyn PhysicalExpr>,
        requested: &DataType,
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        let Ok(index) = self.logical_file_schema.index_of(column.name()) else {
            return Ok(None);
        };
        let Some(ColumnMapping::Physical(physical_index)) = self.column_mapping.get(index) else {
            return Ok(None);
        };
        let mut logical = &self.logical_file_schema.fields()[index];
        let mut physical = &self.physical_file_schema.fields()[*physical_index];
        let mut leaf: Arc<dyn PhysicalExpr> =
            Arc::new(Column::new(physical.name(), *physical_index));
        if !path.is_empty() {
            let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>() else {
                return Ok(None);
            };
            let mut args = vec![leaf];
            for name in path {
                let (DataType::Struct(fields), DataType::Struct(actual)) =
                    (logical.data_type(), physical.data_type())
                else {
                    return Ok(None);
                };
                let Some((_, field)) = fields.find(name) else {
                    return Ok(None);
                };
                let Some((_, source)) = find_matching_struct_field(actual, field, self.matching)?
                else {
                    if field_default(field)?.is_some() {
                        return Ok(None);
                    }
                    return Ok(Some(Arc::new(Literal::new(ScalarValue::try_from(
                        requested,
                    )?))));
                };
                args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(
                    source.name().clone(),
                )))));
                logical = field;
                physical = source;
            }
            leaf = Arc::new(ScalarFunctionExpr::try_new(
                Arc::new(function.fun().clone()),
                args,
                self.physical_file_schema,
                Arc::new(function.config_options().clone()),
            )?);
        }
        let target = logical.as_ref().clone().with_data_type(requested.clone());
        if self.cast_mode == SchemaEvolutionCastMode::Parquet {
            validate_parquet_field(logical.name(), &target, physical, self.matching)?;
        }
        // DataFusion clips nested casts by name. Expose a cast in the file's
        // own schema, then adapt the retained fields by ID or physical name
        // as usual, including renames and type promotions.
        let clipped;
        if path.is_empty() && requested != physical.data_type() {
            let Some(projected) = physical_projection(physical, &target, self.matching)? else {
                // An older file can lack the requested child. Evolve the full
                // column first so the cast still has overlapping fields.
                return Ok(None);
            };
            clipped = projected;
            if clipped.data_type() != physical.data_type() {
                leaf = Arc::new(CastExpr::new_with_target_field(
                    leaf,
                    Arc::clone(&clipped),
                    None,
                ));
                physical = &clipped;
            }
        }
        if requested == physical.data_type()
            && !field_needs_same_type_nullability_check(&target)
            && !field_needs_time_truncation(Some(physical), &target)
        {
            return Ok(Some(leaf));
        }
        Ok(Some(self.apply_type_cast(leaf, &target, physical)?.data))
    }

    fn rewrite_expr(
        &self,
        expr: Arc<dyn PhysicalExpr>,
    ) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
        if self.cast_mode != SchemaEvolutionCastMode::Parquet
            && let Some(transformed) = self.try_rewrite_struct_field_access(&expr)?
        {
            return Ok(Transformed::yes(transformed));
        }
        if let Some(column) = expr.downcast_ref::<Column>() {
            return self.rewrite_column(Arc::clone(&expr), column);
        }
        Ok(Transformed::no(expr))
    }

    fn try_rewrite_struct_field_access(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        let get_field_expr =
            match ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref()) {
                Some(expr) => expr,
                None => return Ok(None),
            };

        let source_expr = match get_field_expr.args().first() {
            Some(expr) => expr,
            None => return Ok(None),
        };
        let field_name_expr = match get_field_expr.args().get(1) {
            Some(expr) => expr,
            None => return Ok(None),
        };

        let lit = match field_name_expr.downcast_ref::<expressions::Literal>() {
            Some(lit) => lit,
            None => return Ok(None),
        };
        let field_name = match lit.value().try_as_str().flatten() {
            Some(name) => name,
            None => return Ok(None),
        };

        let column = match source_expr.downcast_ref::<Column>() {
            Some(column) => column,
            None => return Ok(None),
        };

        let logical_field_index = match self.logical_file_schema.index_of(column.name()) {
            Ok(index) => index,
            Err(_) => return Ok(None),
        };
        let physical_field_index = match self.column_mapping.get(logical_field_index) {
            Some(ColumnMapping::Physical(index)) => *index,
            _ => return Ok(None),
        };
        let physical_field = self.physical_file_schema.field(physical_field_index);
        let physical_struct_fields = match physical_field.data_type() {
            DataType::Struct(fields) => fields,
            _ => return Ok(None),
        };
        let logical_field = self.logical_file_schema.field(logical_field_index);
        let logical_struct_fields = match logical_field.data_type() {
            DataType::Struct(fields) => fields,
            _ => return Ok(None),
        };
        let logical_struct_field = match logical_struct_fields
            .iter()
            .find(|f| f.name() == field_name)
        {
            Some(field) => field,
            None => return Ok(None),
        };
        if find_matching_struct_field(physical_struct_fields, logical_struct_field, self.matching)?
            .is_some()
        {
            return Ok(None);
        }

        // The structural cast also preserves null parents when a child has a default.
        if field_default(logical_struct_field)?.is_some() {
            return Ok(None);
        }
        if !logical_struct_field.is_nullable() && self.matching == StructFieldMatching::FieldId {
            return exec_err!(
                "Required field '{}' is missing and has no default",
                logical_struct_field.name()
            );
        }
        let null_value = ScalarValue::Null.cast_to(logical_struct_field.data_type())?;
        Ok(Some(Arc::new(Literal::new(null_value))))
    }

    fn rewrite_column(
        &self,
        expr: Arc<dyn PhysicalExpr>,
        column: &Column,
    ) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
        let logical_field_index = match self.logical_file_schema.index_of(column.name()) {
            Ok(index) => index,
            Err(_) => {
                if self
                    .physical_file_schema
                    .field_with_name(column.name())
                    .is_ok()
                {
                    return Ok(Transformed::no(expr));
                } else {
                    return exec_err!(
                        "Column '{}' not found in either logical or physical schema",
                        column.name()
                    );
                }
            }
        };

        let logical_field = self.logical_file_schema.field(logical_field_index);

        match &self.column_mapping[logical_field_index] {
            ColumnMapping::Physical(physical_index) => {
                let physical_field = self.physical_file_schema.field(*physical_index);
                self.handle_existing_column(
                    expr,
                    column,
                    logical_field,
                    physical_field,
                    *physical_index,
                )
            }
            ColumnMapping::Missing(default_value) => {
                if let Some(default_value) = default_value {
                    if logical_field.data_type().is_nested()
                        && logical_field
                            .metadata()
                            .contains_key(FIELD_DEFAULT_METADATA_KEY)
                    {
                        return Ok(Transformed::yes(Arc::new(
                            SchemaEvolutionDefaultExpr::try_new(Arc::new(logical_field.clone()))?,
                        )));
                    }
                    Ok(Transformed::yes(Arc::new(Literal::new(
                        default_value.clone(),
                    ))))
                } else if logical_field.is_nullable() {
                    let null_value = ScalarValue::Null.cast_to(logical_field.data_type())?;
                    Ok(Transformed::yes(Arc::new(Literal::new(null_value))))
                } else {
                    exec_err!(
                        "Non-nullable column '{}' is missing from physical schema and no default value provided",
                        column.name()
                    )
                }
            }
            ColumnMapping::Ambiguous(error) => Err(DataFusionError::Shared(Arc::clone(error))),
        }
    }

    fn handle_existing_column(
        &self,
        expr: Arc<dyn PhysicalExpr>,
        column: &Column,
        logical_field: &Field,
        physical_field: &Field,
        physical_index: usize,
    ) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
        let needs_column_update =
            column.index() != physical_index || column.name() != physical_field.name();
        let needs_type_cast = logical_field.data_type() != physical_field.data_type()
            || field_needs_same_type_nullability_check(logical_field)
            || field_needs_time_truncation(Some(physical_field), logical_field);

        match (needs_column_update, needs_type_cast) {
            (false, false) => Ok(Transformed::no(expr)),
            (true, false) => {
                let new_column =
                    Column::new_with_schema(physical_field.name(), self.physical_file_schema)?;
                Ok(Transformed::yes(Arc::new(new_column)))
            }
            (false, true) => self.apply_type_cast(expr, logical_field, physical_field),
            (true, true) => {
                let new_column =
                    Column::new_with_schema(physical_field.name(), self.physical_file_schema)?;
                self.apply_type_cast(Arc::new(new_column), logical_field, physical_field)
            }
        }
    }

    fn apply_type_cast(
        &self,
        column_expr: Arc<dyn PhysicalExpr>,
        logical_field: &Field,
        physical_field: &Field,
    ) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
        if self.cast_mode == SchemaEvolutionCastMode::Parquet
            && logical_field.data_type().is_nested()
        {
            validate_parquet_field(
                logical_field.name(),
                logical_field,
                &Arc::new(physical_field.clone()),
                self.matching,
            )?;
        }
        if !can_cast_field_with_schema_evolution(
            physical_field,
            logical_field,
            self.matching,
            self.cast_mode,
        )? {
            return exec_err!(
                "Cannot cast column '{}' from '{}' (physical) to '{}' (logical)",
                logical_field.name(),
                physical_field.data_type(),
                logical_field.data_type()
            );
        }

        if matches!(
            self.matching,
            StructFieldMatching::Name | StructFieldMatching::CaseInsensitiveName
        ) && is_pure_name_structural_narrowing(physical_field, logical_field)
        {
            return Ok(Transformed::yes(Arc::new(CastExpr::new_with_target_field(
                column_expr,
                Arc::new(logical_field.clone()),
                None,
            ))));
        }

        let input_field = Arc::new(physical_field.clone());
        let target_field = Arc::new(logical_field.clone());
        let cast = SchemaEvolutionCastColumnExpr::from_parts(
            column_expr,
            input_field,
            target_field,
            None,
            self.matching,
            self.cast_mode,
        );
        Ok(Transformed::yes(Arc::new(cast)))
    }
}

/// Translate a projected array field path back to the physical schema.
/// Decline the whole projection when any child is absent or ambiguous.
fn physical_projection(
    source: &Arc<Field>,
    target: &Field,
    matching: StructFieldMatching,
) -> Result<Option<Arc<Field>>> {
    let ty = match (source.data_type(), target.data_type()) {
        (DataType::List(item), DataType::List(requested)) => {
            physical_projection(item, requested, matching)?.map(DataType::List)
        }
        (DataType::LargeList(item), DataType::LargeList(requested)) => {
            physical_projection(item, requested, matching)?.map(DataType::LargeList)
        }
        (DataType::Struct(fields), DataType::Struct(requested)) if requested.len() == 1 => {
            let Some((_, child)) = find_matching_struct_field(fields, &requested[0], matching)?
            else {
                return Ok(None);
            };
            if fields.iter().filter(|f| f.name() == child.name()).count() != 1 {
                return Ok(None);
            }
            physical_projection(child, &requested[0], matching)?
                .map(|field| DataType::Struct(vec![field].into()))
        }
        _ => return Ok(Some(Arc::clone(source))),
    };
    Ok(ty.map(|ty| Arc::new(source.as_ref().clone().with_data_type(ty))))
}

fn narrow_parquet_struct(ty: &DataType, path: &[&str], requested: &DataType) -> Option<DataType> {
    let Some((name, tail)) = path.split_first() else {
        return Some(requested.clone());
    };
    let DataType::Struct(fields) = ty else {
        return None;
    };
    let (_, child) = fields.find(name)?;
    let ty = narrow_parquet_struct(child.data_type(), tail, requested)?;
    Some(DataType::Struct(
        vec![child.as_ref().clone().with_data_type(ty)].into(),
    ))
}

fn narrow_parquet_collection(
    ty: &DataType,
    path: &[&str],
    requested: &DataType,
) -> Option<DataType> {
    let narrow = |item: &Arc<Field>| {
        let ty = narrow_parquet_struct(item.data_type(), path, requested)?;
        Some(Arc::new(item.as_ref().clone().with_data_type(ty)))
    };
    Some(match ty {
        DataType::List(item) => DataType::List(narrow(item)?),
        DataType::LargeList(item) => DataType::LargeList(narrow(item)?),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(narrow(item)?, *size),
        DataType::Map(_, _) if path.is_empty() => narrow_parquet_map(ty, false, requested)?,
        _ => return None,
    })
}

fn narrow_parquet_map(ty: &DataType, project_key: bool, requested: &DataType) -> Option<DataType> {
    let DataType::Map(entries, sorted) = ty else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    let [key, value] = fields.as_ref() else {
        return None;
    };
    let project =
        |field: &Arc<Field>| Arc::new(field.as_ref().clone().with_data_type(requested.clone()));
    let fields = if project_key {
        [project(key), Arc::clone(value)]
    } else {
        [Arc::clone(key), project(value)]
    };
    Some(DataType::Map(
        Arc::new(
            entries
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(fields.into())),
        ),
        *sorted,
    ))
}

fn literal_field_name(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    expr.downcast_ref::<Literal>()?
        .value()
        .try_as_str()
        .flatten()
}

/// Collect paths from both variadic get_field and chained get_field expressions.
fn parquet_struct_access<'a>(
    expr: &'a Arc<dyn PhysicalExpr>,
    path: &mut Vec<&'a str>,
) -> Option<&'a Column> {
    if let Some(column) = expr.downcast_ref::<Column>() {
        return Some(column);
    }
    let function = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref())?;
    let (root, fields) = function.args().split_first()?;
    let column = parquet_struct_access(root, path)?;
    for field in fields {
        path.push(literal_field_name(field)?);
    }
    Some(column)
}

/// Returns whether DataFusion's name-based nested cast is equivalent to Sail's cast.
/// Keeping the native cast for these shapes lets Parquet derive a leaf-level projection.
fn is_pure_name_structural_narrowing(source: &Field, target: &Field) -> bool {
    is_pure_name_structural_narrowing_inner(source, target, false)
}

fn is_pure_name_structural_narrowing_inner(
    source: &Field,
    target: &Field,
    check_nullability: bool,
) -> bool {
    if check_nullability && source.is_nullable() && !target.is_nullable() {
        // DataFusion's nested_struct::validate_field_compatibility statically
        // rejects nullable -> non-nullable child fields, whereas Sail's cast
        // validates non-nullability at runtime.
        return false;
    }
    if field_needs_same_type_nullability_check(target) {
        return false;
    }
    if is_variant_arrow_field(source)
        || is_variant_arrow_field(target)
        || is_variant_storage_type(source.data_type())
        || is_variant_storage_type(target.data_type())
    {
        return false;
    }

    match (source.data_type(), target.data_type()) {
        (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
            let mut seen = HashSet::with_capacity(source_fields.len());
            if !source_fields.iter().all(|f| seen.insert(f.name().as_str())) {
                return false;
            }
            target_fields.iter().all(|target_field| {
                source_fields
                    .iter()
                    .find(|source_field| source_field.name() == target_field.name())
                    .is_some_and(|source_field| {
                        is_pure_name_structural_narrowing_inner(source_field, target_field, true)
                    })
            })
        }
        (DataType::List(source_item), DataType::List(target_item))
        | (DataType::LargeList(source_item), DataType::LargeList(target_item)) => {
            is_pure_name_structural_narrowing_inner(source_item, target_item, true)
        }
        _ => {
            source.data_type() == target.data_type()
                && !source.data_type().is_nested()
                && !target.data_type().is_nested()
                && !field_needs_time_truncation(Some(source), target)
        }
    }
}

fn target_type_can_hold_nulls(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| field.is_nullable() && target_type_can_hold_nulls(field.data_type())),
        DataType::RunEndEncoded(_, values) => {
            values.is_nullable() && target_type_can_hold_nulls(values.data_type())
        }
        _ => true,
    }
}

fn is_run_ends_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn can_cast_field_with_schema_evolution(
    source: &Field,
    target: &Field,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<bool> {
    // 1. Null source
    if source.data_type() == &DataType::Null {
        return Ok(target.is_nullable() && target_type_can_hold_nulls(target.data_type()));
    }
    // 2. Variant storage / binary variant
    if is_binary_variant_field(source) && is_binary_variant_field(target) {
        return Ok(true);
    }
    if is_variant_arrow_field(target) && is_variant_storage_type(source.data_type()) {
        return Ok(true);
    }
    // 3. Same DataType
    if source.data_type() == target.data_type() {
        return Ok(true);
    }
    // 4. Target::RunEndEncoded (REE -> REE and Non-REE incl. Dict -> REE)
    if let DataType::RunEndEncoded(to_ends, to_vals) = target.data_type() {
        if !is_run_ends_type(to_ends.data_type()) {
            return Ok(false);
        }
        if let DataType::RunEndEncoded(from_ends, from_vals) = source.data_type() {
            return Ok(is_run_ends_type(from_ends.data_type())
                && can_cast_types(from_ends.data_type(), to_ends.data_type())
                && can_cast_field_with_schema_evolution(from_vals, to_vals, matching, cast_mode)?);
        }
        return Ok(
            can_cast_field_with_schema_evolution(source, to_vals, matching, cast_mode)?
                && can_cast_types(to_vals.data_type(), target.data_type()),
        );
    }
    // 5. Source::RunEndEncoded (Target is non-REE; includes REE -> Dict)
    if let DataType::RunEndEncoded(from_ends, from_vals) = source.data_type() {
        return Ok(is_run_ends_type(from_ends.data_type())
            && can_cast_field_with_schema_evolution(from_vals, target, matching, cast_mode)?);
    }
    // 6. Target::Dictionary (neither is REE; handles Dict -> Dict and Non-Dict -> Dict)
    if let DataType::Dictionary(to_key, to_val) = target.data_type() {
        if let DataType::Dictionary(from_key, from_val) = source.data_type() {
            if !can_cast_types(from_key, to_key) {
                return Ok(false);
            }
            let source_val_field = Field::new("value", from_val.as_ref().clone(), true);
            let target_val_field = Field::new("value", to_val.as_ref().clone(), true);
            return can_cast_field_with_schema_evolution(
                &source_val_field,
                &target_val_field,
                matching,
                cast_mode,
            );
        }
        let value_target = Field::new(target.name(), to_val.as_ref().clone(), target.is_nullable());
        return Ok(can_cast_field_with_schema_evolution(
            source,
            &value_target,
            matching,
            cast_mode,
        )? && can_cast_types(to_val, target.data_type()));
    }
    // 7. Source::Dictionary (Target is non-Dict and non-REE)
    if let DataType::Dictionary(_, from_val) = source.data_type() {
        let unpacked_field = source.clone().with_data_type(from_val.as_ref().clone());
        return can_cast_field_with_schema_evolution(&unpacked_field, target, matching, cast_mode);
    }
    // 8. Parquet special casts
    if cast_mode == SchemaEvolutionCastMode::Parquet
        && (parquet_temporal_storage_cast(source.data_type(), target.data_type()).is_some()
            || (source.data_type().is_decimal() && is_parquet_integer_target(target.data_type()))
            || fixed_decimal_byte_width(source, target.data_type()).is_some())
    {
        return Ok(true);
    }
    // 9. Structural targets & 10. Leaf fallback
    match (source.data_type(), target.data_type()) {
        (DataType::Struct(from_fields), DataType::Struct(to_fields)) => {
            validate_struct_compatibility_with_variant(
                from_fields,
                to_fields,
                matching,
                cast_mode,
            )?;
            Ok(true)
        }
        (
            DataType::List(from_elem)
            | DataType::LargeList(from_elem)
            | DataType::FixedSizeList(from_elem, _)
            | DataType::ListView(from_elem)
            | DataType::LargeListView(from_elem),
            DataType::List(to_elem)
            | DataType::LargeList(to_elem)
            | DataType::ListView(to_elem)
            | DataType::LargeListView(to_elem),
        ) => can_cast_field_with_schema_evolution(from_elem, to_elem, matching, cast_mode),
        (
            DataType::FixedSizeList(from_elem, from_len),
            DataType::FixedSizeList(to_elem, to_len),
        ) => {
            if from_len != to_len {
                return Ok(false);
            }
            can_cast_field_with_schema_evolution(from_elem, to_elem, matching, cast_mode)
        }
        (DataType::Map(from_entries, _), DataType::Map(to_entries, _)) => {
            validate_map_entries_compatibility(from_entries, to_entries, matching, cast_mode)?;
            Ok(true)
        }
        (DataType::Union(from_fields, from_mode), DataType::Union(to_fields, to_mode)) => {
            can_cast_union_fields(
                from_fields,
                *from_mode,
                to_fields,
                *to_mode,
                matching,
                cast_mode,
            )
        }
        _ => Ok(can_cast_types(source.data_type(), target.data_type())),
    }
}

fn can_cast_union_fields(
    source_fields: &UnionFields,
    source_mode: UnionMode,
    target_fields: &UnionFields,
    target_mode: UnionMode,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<bool> {
    if source_mode != target_mode || source_fields.len() != target_fields.len() {
        return Ok(false);
    }
    for (target_id, target_field) in target_fields.iter() {
        let Some((_, source_field)) = source_fields
            .iter()
            .find(|(source_id, _)| *source_id == target_id)
        else {
            return Ok(false);
        };
        if !can_cast_field_with_schema_evolution(source_field, target_field, matching, cast_mode)? {
            return Ok(false);
        }
    }
    Ok(true)
}

const DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY: &str = "delta.columnMapping.physicalName";
// Delta kernel schemas, Arrow Parquet readers, and Delta's physical schema builder use
// different field-ID metadata spellings, all of which represent the same identity.
const STRUCT_FIELD_ID_METADATA_KEYS: [&str; 3] = [
    "delta.columnMapping.id",
    PARQUET_FIELD_ID_META_KEY,
    "parquet.field.id",
];

fn struct_field_id(field: &Field) -> Option<&str> {
    STRUCT_FIELD_ID_METADATA_KEYS
        .iter()
        .find_map(|key| field.metadata().get(key).map(String::as_str))
}

pub(crate) fn has_exact_positional_names(
    source: &[Arc<Field>],
    target: &[Arc<Field>],
    matching: StructFieldMatching,
) -> bool {
    matches!(
        matching,
        StructFieldMatching::Name | StructFieldMatching::CaseInsensitiveName
    ) && source.len() == target.len()
        && source.iter().zip(target).all(|(s, t)| s.name() == t.name())
}

pub fn find_matching_struct_field<'a>(
    source_fields: &'a [Arc<Field>],
    target_field: &Field,
    matching: StructFieldMatching,
) -> Result<Option<(usize, &'a Arc<Field>)>> {
    Ok(match matching {
        StructFieldMatching::Name => source_fields
            .iter()
            .enumerate()
            .find(|(_, source)| source.name() == target_field.name()),
        StructFieldMatching::CaseInsensitiveName => {
            let name = target_field.name().to_lowercase();
            let mut fields = source_fields
                .iter()
                .enumerate()
                .filter(|(_, source)| source.name().to_lowercase() == name);
            let field = fields.next();
            if fields.next().is_some() {
                return exec_err!("Multiple physical fields match '{}'", target_field.name());
            }
            field
        }
        StructFieldMatching::PhysicalName => {
            // Synthetic list/map wrappers are matched by their container handlers; only
            // actual Delta struct fields with physicalName metadata reach this branch.
            let physical_name = target_field
                .metadata()
                .get(DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY);
            let Some(physical_name) = physical_name else {
                return Ok(None);
            };
            source_fields
                .iter()
                .enumerate()
                .find(|(_, source)| source.name() == physical_name)
        }
        StructFieldMatching::FieldId => {
            if let Some(target_id) = struct_field_id(target_field) {
                let mut identified = source_fields
                    .iter()
                    .enumerate()
                    .filter(|(_, source)| struct_field_id(source) == Some(target_id));
                if let Some(found) = identified.next() {
                    if identified.next().is_some() {
                        return exec_err!("Multiple physical fields match field ID {target_id}");
                    }
                    return Ok(Some(found));
                }
            } else if let Some(physical_name) = target_field
                .metadata()
                .get(FIELD_PHYSICAL_NAME_METADATA_KEY)
            {
                let mut matches = source_fields
                    .iter()
                    .enumerate()
                    .filter(|(_, source)| source.name() == physical_name);
                let found = matches.next();
                if matches.next().is_some() {
                    return exec_err!("Multiple physical fields match '{physical_name}'");
                }
                return Ok(found);
            }
            let aliases: Vec<String> = target_field
                .metadata()
                .get(FIELD_ALIASES_METADATA_KEY)
                .map(|value| serde_json::from_str(value))
                .transpose()
                .map_err(|error| DataFusionError::External(Box::new(error)))?
                .unwrap_or_default();
            let mut matches = source_fields.iter().enumerate().filter(|(_, source)| {
                match struct_field_id(source) {
                    Some(_) => false,
                    None => aliases.contains(source.name()),
                }
            });
            let found = matches.next();
            if matches.next().is_some() {
                return exec_err!(
                    "Multiple physical fields match aliases of {}",
                    target_field.name()
                );
            }
            found
        }
    })
}

#[derive(Debug, Clone, Copy)]
enum FieldIndexSlot {
    Single(usize),
    Ambiguous,
}

enum StructFieldIndexKind<'a> {
    Name(HashMap<&'a str, usize>),
    CaseInsensitiveName(HashMap<String, FieldIndexSlot>),
    PhysicalName(HashMap<&'a str, usize>),
    FieldId {
        by_id: HashMap<&'a str, FieldIndexSlot>,
        by_name: HashMap<&'a str, FieldIndexSlot>,
        unidentified_by_name: HashMap<&'a str, FieldIndexSlot>,
    },
}

/// Pre-indexed view over a slice of physical fields for $O(1)$ amortized lookups
/// matching [`find_matching_struct_field`] semantics across all [`StructFieldMatching`] modes.
pub struct StructFieldIndex<'a> {
    source_fields: &'a [Arc<Field>],
    kind: StructFieldIndexKind<'a>,
}

impl<'a> StructFieldIndex<'a> {
    pub fn new(source_fields: &'a [Arc<Field>], matching: StructFieldMatching) -> Self {
        let kind = match matching {
            StructFieldMatching::Name => {
                let mut by_name = HashMap::with_capacity(source_fields.len());
                for (idx, field) in source_fields.iter().enumerate() {
                    by_name.entry(field.name().as_str()).or_insert(idx);
                }
                StructFieldIndexKind::Name(by_name)
            }
            StructFieldMatching::CaseInsensitiveName => {
                let mut by_lower = HashMap::with_capacity(source_fields.len());
                for (idx, field) in source_fields.iter().enumerate() {
                    by_lower
                        .entry(field.name().to_lowercase())
                        .and_modify(|slot| *slot = FieldIndexSlot::Ambiguous)
                        .or_insert(FieldIndexSlot::Single(idx));
                }
                StructFieldIndexKind::CaseInsensitiveName(by_lower)
            }
            StructFieldMatching::PhysicalName => {
                let mut by_name = HashMap::with_capacity(source_fields.len());
                for (idx, field) in source_fields.iter().enumerate() {
                    by_name.entry(field.name().as_str()).or_insert(idx);
                }
                StructFieldIndexKind::PhysicalName(by_name)
            }
            StructFieldMatching::FieldId => {
                let mut by_id = HashMap::new();
                let mut by_name = HashMap::with_capacity(source_fields.len());
                let mut unidentified_by_name = HashMap::new();
                for (idx, field) in source_fields.iter().enumerate() {
                    by_name
                        .entry(field.name().as_str())
                        .and_modify(|slot| *slot = FieldIndexSlot::Ambiguous)
                        .or_insert(FieldIndexSlot::Single(idx));
                    if let Some(id) = struct_field_id(field) {
                        by_id
                            .entry(id)
                            .and_modify(|slot| *slot = FieldIndexSlot::Ambiguous)
                            .or_insert(FieldIndexSlot::Single(idx));
                    } else {
                        unidentified_by_name
                            .entry(field.name().as_str())
                            .and_modify(|slot| *slot = FieldIndexSlot::Ambiguous)
                            .or_insert(FieldIndexSlot::Single(idx));
                    }
                }
                StructFieldIndexKind::FieldId {
                    by_id,
                    by_name,
                    unidentified_by_name,
                }
            }
        };
        Self {
            source_fields,
            kind,
        }
    }

    pub fn find_matching_field(
        &self,
        target_field: &Field,
    ) -> Result<Option<(usize, &'a Arc<Field>)>> {
        match &self.kind {
            StructFieldIndexKind::Name(by_name) => Ok(by_name
                .get(target_field.name().as_str())
                .and_then(|&idx| self.source_fields.get(idx).map(|f| (idx, f)))),
            StructFieldIndexKind::CaseInsensitiveName(by_lower) => {
                match by_lower.get(&target_field.name().to_lowercase()) {
                    Some(&FieldIndexSlot::Single(idx)) => {
                        Ok(self.source_fields.get(idx).map(|f| (idx, f)))
                    }
                    Some(FieldIndexSlot::Ambiguous) => {
                        exec_err!("Multiple physical fields match '{}'", target_field.name())
                    }
                    None => Ok(None),
                }
            }
            StructFieldIndexKind::PhysicalName(by_name) => {
                let Some(physical_name) = target_field
                    .metadata()
                    .get(DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY)
                else {
                    return Ok(None);
                };
                Ok(by_name
                    .get(physical_name.as_str())
                    .and_then(|&idx| self.source_fields.get(idx).map(|f| (idx, f))))
            }
            StructFieldIndexKind::FieldId {
                by_id,
                by_name,
                unidentified_by_name,
            } => {
                if let Some(target_id) = struct_field_id(target_field) {
                    match by_id.get(target_id) {
                        Some(&FieldIndexSlot::Single(idx)) => {
                            return Ok(self.source_fields.get(idx).map(|f| (idx, f)));
                        }
                        Some(FieldIndexSlot::Ambiguous) => {
                            return exec_err!(
                                "Multiple physical fields match field ID {target_id}"
                            );
                        }
                        None => {}
                    }
                } else if let Some(physical_name) = target_field
                    .metadata()
                    .get(FIELD_PHYSICAL_NAME_METADATA_KEY)
                {
                    return match by_name.get(physical_name.as_str()) {
                        Some(&FieldIndexSlot::Single(idx)) => {
                            Ok(self.source_fields.get(idx).map(|f| (idx, f)))
                        }
                        Some(FieldIndexSlot::Ambiguous) => {
                            exec_err!("Multiple physical fields match '{physical_name}'")
                        }
                        None => Ok(None),
                    };
                }
                let aliases: Vec<String> = target_field
                    .metadata()
                    .get(FIELD_ALIASES_METADATA_KEY)
                    .map(|value| serde_json::from_str(value))
                    .transpose()
                    .map_err(|error| DataFusionError::External(Box::new(error)))?
                    .unwrap_or_default();
                let mut found: Option<usize> = None;
                for alias in &aliases {
                    match unidentified_by_name.get(alias.as_str()) {
                        Some(&FieldIndexSlot::Single(idx)) => match found {
                            None => found = Some(idx),
                            Some(prev) if prev == idx => {}
                            Some(_) => {
                                return exec_err!(
                                    "Multiple physical fields match aliases of {}",
                                    target_field.name()
                                );
                            }
                        },
                        Some(FieldIndexSlot::Ambiguous) => {
                            return exec_err!(
                                "Multiple physical fields match aliases of {}",
                                target_field.name()
                            );
                        }
                        None => {}
                    }
                }
                Ok(found.and_then(|idx| self.source_fields.get(idx).map(|f| (idx, f))))
            }
        }
    }
}

/// Maps logical `target_schema` fields to deduplicated physical column ordinals in `file_schema`
/// in $O(N + M)$ time, returning `None` when the projection is the identity mapping.
pub fn project_file_schema_indices(
    file_schema: &Schema,
    target_schema: &Schema,
    field_matching: StructFieldMatching,
) -> Result<Option<Vec<usize>>> {
    let file_fields = file_schema.fields();
    let target_fields = target_schema.fields();
    if target_fields.is_empty() {
        return Ok((!file_fields.is_empty()).then(Vec::new));
    }

    let mut projection = Vec::with_capacity(target_fields.len());
    if target_fields.len() == 1 {
        if let Some((idx, _)) =
            find_matching_struct_field(file_fields, &target_fields[0], field_matching)?
        {
            projection.push(idx);
        }
    } else {
        let index = StructFieldIndex::new(file_fields, field_matching);
        let mut seen = vec![false; file_fields.len()];
        for field in target_fields {
            if let Some((idx, _)) = index.find_matching_field(field)?
                && !seen[idx]
            {
                seen[idx] = true;
                projection.push(idx);
            }
        }
    }

    let identity_projection = projection.len() == file_fields.len()
        && projection
            .iter()
            .enumerate()
            .all(|(idx, value)| idx == *value);

    Ok((!identity_projection).then_some(projection))
}

fn validate_struct_compatibility_with_variant(
    source_fields: &[Arc<Field>],
    target_fields: &[Arc<Field>],
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<()> {
    if has_exact_positional_names(source_fields, target_fields, matching) {
        for (source_field, target_field) in source_fields.iter().zip(target_fields.iter()) {
            if !can_cast_field_with_schema_evolution(
                source_field,
                target_field,
                matching,
                cast_mode,
            )? {
                return exec_err!(
                    "Cannot cast struct field '{}' from type {} to type {}",
                    target_field.name(),
                    source_field.data_type(),
                    target_field.data_type()
                );
            }
        }
        return Ok(());
    }

    if cast_mode != SchemaEvolutionCastMode::Parquet
        && matching == StructFieldMatching::Name
        && !target_fields.iter().any(|target| {
            find_matching_struct_field(source_fields, target, matching)
                .is_ok_and(|field| field.is_some())
        })
    {
        return exec_err!(
            "Cannot cast struct with {} fields to {} fields because there is no field name overlap",
            source_fields.len(),
            target_fields.len()
        );
    }

    for target_field in target_fields {
        match find_matching_struct_field(source_fields, target_field, matching)? {
            Some((_, source_field)) => {
                if !can_cast_field_with_schema_evolution(
                    source_field,
                    target_field,
                    matching,
                    cast_mode,
                )? {
                    return exec_err!(
                        "Cannot cast struct field '{}' from type {} to type {}",
                        target_field.name(),
                        source_field.data_type(),
                        target_field.data_type()
                    );
                }
            }
            None if target_field.is_nullable() => {}
            None if field_default(target_field)?.is_some_and(|value| !value.is_null()) => {}
            None => {
                return exec_err!(
                    "Cannot cast struct: target field '{}' is non-nullable but missing from source. \
                     Cannot fill with NULL.",
                    target_field.name()
                );
            }
        }
    }

    Ok(())
}

fn map_entry_index(
    source_fields: &Fields,
    target_index: usize,
    target_field: &Field,
    cast_mode: SchemaEvolutionCastMode,
) -> Option<usize> {
    if cast_mode == SchemaEvolutionCastMode::Parquet {
        // Legacy Parquet maps identify the key and value by their position.
        (target_index < source_fields.len()).then_some(target_index)
    } else {
        source_fields.find(target_field.name()).map(|(i, _)| i)
    }
}

fn validate_map_entries_compatibility(
    source_entries: &Field,
    target_entries: &Field,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<()> {
    let (DataType::Struct(source_fields), DataType::Struct(target_fields)) =
        (source_entries.data_type(), target_entries.data_type())
    else {
        return exec_err!("map entries must use struct types");
    };

    for (index, target_field) in target_fields.iter().enumerate() {
        match map_entry_index(source_fields, index, target_field, cast_mode)
            .map(|i| &source_fields[i])
        {
            Some(source_field)
                if can_cast_field_with_schema_evolution(
                    source_field,
                    target_field,
                    matching,
                    cast_mode,
                )? => {}
            Some(source_field) => {
                return exec_err!(
                    "Cannot cast map entry '{}' from type {} to type {}",
                    target_field.name(),
                    source_field.data_type(),
                    target_field.data_type()
                );
            }
            None if target_field.is_nullable() => {}
            None => {
                return exec_err!(
                    "Cannot cast map: target entry '{}' is non-nullable but missing from source. \
                     Cannot fill with NULL.",
                    target_field.name()
                );
            }
        }
    }

    Ok(())
}

#[derive(Debug, Clone, Eq)]
pub struct SchemaEvolutionCastColumnExpr {
    expr: Arc<dyn PhysicalExpr>,
    input_field: Arc<Field>,
    target_field: Arc<Field>,
    cast_options: CastOptions<'static>,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
}

impl PartialEq for SchemaEvolutionCastColumnExpr {
    fn eq(&self, other: &Self) -> bool {
        self.expr.eq(&other.expr)
            && self.input_field.eq(&other.input_field)
            && self.target_field.eq(&other.target_field)
            && self.cast_options.eq(&other.cast_options)
            && self.matching.eq(&other.matching)
            && self.cast_mode.eq(&other.cast_mode)
    }
}

impl std::hash::Hash for SchemaEvolutionCastColumnExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.expr.hash(state);
        self.input_field.hash(state);
        self.target_field.hash(state);
        self.cast_options.hash(state);
        self.matching.hash(state);
        self.cast_mode.hash(state);
    }
}

impl std::fmt::Display for SchemaEvolutionCastColumnExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SCHEMA_EVOLUTION_CAST_COLUMN({} AS {:?})",
            self.expr,
            self.target_field.data_type()
        )
    }
}

impl SchemaEvolutionCastColumnExpr {
    pub fn new(
        expr: Arc<dyn PhysicalExpr>,
        input_field: Arc<Field>,
        target_field: Arc<Field>,
        cast_options: Option<CastOptions<'static>>,
    ) -> Self {
        Self::new_with_matching(
            expr,
            input_field,
            target_field,
            cast_options,
            StructFieldMatching::Name,
        )
    }

    pub fn new_with_matching(
        expr: Arc<dyn PhysicalExpr>,
        input_field: Arc<Field>,
        target_field: Arc<Field>,
        cast_options: Option<CastOptions<'static>>,
        matching: StructFieldMatching,
    ) -> Self {
        Self::from_parts(
            expr,
            input_field,
            target_field,
            cast_options,
            matching,
            SchemaEvolutionCastMode::Strict,
        )
    }

    pub fn new_relaxed_timezone(
        expr: Arc<dyn PhysicalExpr>,
        input_field: Arc<Field>,
        target_field: Arc<Field>,
        cast_options: Option<CastOptions<'static>>,
        matching: StructFieldMatching,
    ) -> Self {
        Self::from_parts(
            expr,
            input_field,
            target_field,
            cast_options,
            matching,
            SchemaEvolutionCastMode::RelaxedTimezone,
        )
    }

    pub fn from_parts(
        expr: Arc<dyn PhysicalExpr>,
        input_field: Arc<Field>,
        target_field: Arc<Field>,
        cast_options: Option<CastOptions<'static>>,
        matching: StructFieldMatching,
        cast_mode: SchemaEvolutionCastMode,
    ) -> Self {
        Self {
            expr,
            input_field,
            target_field,
            cast_options: cast_options.unwrap_or(DEFAULT_CAST_OPTIONS),
            matching,
            cast_mode,
        }
    }

    pub fn input_field(&self) -> &Arc<Field> {
        &self.input_field
    }

    pub fn target_field(&self) -> &Arc<Field> {
        &self.target_field
    }

    pub const fn matching(&self) -> StructFieldMatching {
        self.matching
    }

    pub const fn cast_mode(&self) -> SchemaEvolutionCastMode {
        self.cast_mode
    }

    fn cast_array(&self, array: &ArrayRef) -> Result<ArrayRef> {
        let casted = cast_array_with_schema_evolution_inner(
            array,
            Some(&self.input_field),
            self.target_field.as_ref(),
            None,
            &self.cast_options,
            self.matching,
            self.cast_mode,
        )?;
        validate_top_level_nullability(&casted, self.target_field.as_ref())?;
        Ok(casted)
    }
}

impl PhysicalExpr for SchemaEvolutionCastColumnExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(self.target_field.data_type().clone())
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(self.target_field.is_nullable())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let value = self.expr.evaluate(batch)?;
        match value {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(self.cast_array(&array)?)),
            ColumnarValue::Scalar(_) if batch.num_rows() == 0 => Ok(ColumnarValue::Array(
                new_null_array_for_schema_evolution(self.target_field.data_type(), 0, true)?,
            )),
            ColumnarValue::Scalar(scalar)
                if scalar.data_type() == *self.target_field.data_type()
                    && !field_needs_same_type_nullability_check(self.target_field.as_ref()) =>
            {
                if !self.target_field.is_nullable() && scalar.is_null() {
                    return exec_err!(
                        "Column '{}' is declared as non-nullable but contains null values",
                        self.target_field.name()
                    );
                }
                Ok(ColumnarValue::Scalar(scalar))
            }
            ColumnarValue::Scalar(scalar) => {
                let as_array = scalar.to_array_of_size(1)?;
                let casted = self.cast_array(&as_array)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    casted.as_ref(),
                    0,
                )?))
            }
        }
    }

    fn return_field(&self, _input_schema: &Schema) -> Result<Arc<Field>> {
        Ok(Arc::clone(&self.target_field))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.expr]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        assert_eq!(children.len(), 1);
        let child = children.pop().ok_or_else(|| {
            DataFusionError::Plan("SchemaEvolutionCastColumnExpr requires a child".to_string())
        })?;
        Ok(Arc::new(Self::from_parts(
            child,
            Arc::clone(&self.input_field),
            Arc::clone(&self.target_field),
            Some(self.cast_options.clone()),
            self.matching,
            self.cast_mode,
        )))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

fn validate_top_level_nullability(array: &ArrayRef, target_field: &Field) -> Result<()> {
    if !target_field.is_nullable() && array.logical_null_count() > 0 {
        return exec_err!(
            "Column '{}' is declared as non-nullable but contains null values",
            target_field.name()
        );
    }
    Ok(())
}

fn validate_run_end_values_nullability(
    values: &ArrayRef,
    column_name: &str,
    values_field: &Field,
    active_mask: Option<&NullBuffer>,
) -> Result<()> {
    if !values_field.is_nullable() && has_unmasked_nulls(values, active_mask) {
        return exec_err!(
            "Column '{}' RunEndEncoded values field '{}' is declared as non-nullable but contains null values",
            column_name,
            values_field.name()
        );
    }
    Ok(())
}

fn has_unmasked_nulls(array: &ArrayRef, parent_nulls: Option<&NullBuffer>) -> bool {
    match parent_nulls {
        None => array.logical_null_count() > 0,
        Some(mask) => array
            .logical_nulls()
            .is_some_and(|nulls| !mask.contains(&nulls)),
    }
}

fn field_has_non_nullable_constraint(field: &Field) -> bool {
    !field.is_nullable() || type_has_non_nullable_constraint(field.data_type())
}

fn type_has_non_nullable_constraint(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(fields) => fields.iter().any(|f| field_has_non_nullable_constraint(f)),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => field_has_non_nullable_constraint(f),
        DataType::Dictionary(_, v) => type_has_non_nullable_constraint(v),
        DataType::RunEndEncoded(_, v) => field_has_non_nullable_constraint(v),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| field_has_non_nullable_constraint(f)),
        _ => false,
    }
}

fn field_needs_logical_null_check(field: &Field) -> bool {
    !field.is_nullable()
        && matches!(
            field.data_type(),
            DataType::Dictionary(_, _) | DataType::Union(_, _) | DataType::RunEndEncoded(_, _)
        )
}

fn validate_child_field_logical_nullability(
    child: &ArrayRef,
    child_field: &Field,
    column_name: &str,
    parent_nulls: Option<&NullBuffer>,
) -> Result<()> {
    if field_needs_logical_null_check(child_field) && has_unmasked_nulls(child, parent_nulls) {
        return exec_err!(
            "Column '{}' field '{}' is declared as non-nullable but contains null values",
            column_name,
            child_field.name()
        );
    }
    Ok(())
}

/// Returns `true` when `field` requires runtime nullability validation even when
/// the physical and logical data types are identical.
///
/// Arrow's `RecordBatch::try_new` and `ArrayData::validate_nulls` only validate
/// physical `nulls()` (not `logical_nulls()`) on `Struct`, `List`, `LargeList`,
/// `FixedSizeList`, and `Map` children, and omit `ListView`, `LargeListView`,
/// `Union`, and `RunEndEncoded` altogether. Thus non-nullable `Dictionary`,
/// `Union`, and `RunEndEncoded` fields (top-level or nested) and non-nullable
/// children of `ListView`, `LargeListView`, `Union`, and `RunEndEncoded` need
/// explicit runtime validation.
pub fn field_needs_same_type_nullability_check(field: &Field) -> bool {
    field_needs_logical_null_check(field)
        || type_needs_same_type_nullability_check(field.data_type())
}

/// Returns `true` when any field in `schema` requires same-type nullability validation.
pub fn schema_needs_same_type_nullability_check(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| field_needs_same_type_nullability_check(field))
}

/// Returns `true` when `data_type` is or contains a child field whose nullability
/// is not fully enforced by Arrow's `ArrayData::validate_nulls` / `RecordBatch::try_new`.
fn type_needs_same_type_nullability_check(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(fields, _) => fields.iter().any(|(_, f)| {
            !f.is_nullable() || type_needs_same_type_nullability_check(f.data_type())
        }),
        DataType::RunEndEncoded(_, values) => {
            !values.is_nullable() || type_needs_same_type_nullability_check(values.data_type())
        }
        DataType::ListView(elem) | DataType::LargeListView(elem) => {
            !elem.is_nullable() || type_needs_same_type_nullability_check(elem.data_type())
        }
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| field_needs_same_type_nullability_check(f)),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => field_needs_same_type_nullability_check(f),
        DataType::Dictionary(_, v) => type_needs_same_type_nullability_check(v),
        _ => false,
    }
}

pub fn cast_array_with_schema_evolution(
    source: &ArrayRef,
    target_field: &Field,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
) -> Result<ArrayRef> {
    let casted = cast_array_with_schema_evolution_inner(
        source,
        None,
        target_field,
        None,
        cast_options,
        matching,
        SchemaEvolutionCastMode::Strict,
    )?;
    validate_top_level_nullability(&casted, target_field)?;
    Ok(casted)
}

pub fn cast_array_with_schema_evolution_relaxed_tz(
    source: &ArrayRef,
    target_field: &Field,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
) -> Result<ArrayRef> {
    let casted = cast_array_with_schema_evolution_inner(
        source,
        None,
        target_field,
        None,
        cast_options,
        matching,
        SchemaEvolutionCastMode::RelaxedTimezone,
    )?;
    validate_top_level_nullability(&casted, target_field)?;
    Ok(casted)
}

fn check_run_end_capacity(len: usize, run_end_type: &DataType) -> Result<()> {
    let max_len = match run_end_type {
        DataType::Int16 => i16::MAX as usize,
        DataType::Int32 => i32::MAX as usize,
        DataType::Int64 => i64::MAX as usize,
        other => {
            return exec_err!("Unsupported RunEndEncoded index type: {other}");
        }
    };
    if len > max_len {
        return Err(datafusion::arrow::error::ArrowError::CastError(format!(
            "Run end index out of range: {len}"
        ))
        .into());
    }
    Ok(())
}

/// Returns `true` when `arrow::compute::take` can panic on `data_type` for some
/// non-empty index arrays:
/// - `take_run` unwraps `T::Native::from_usize(len)` on `RunEndEncoded`
/// - `take_sparse_union_child` calls `new_null_array` on empty children, which
///   panics on empty `Union` or `RunEndEncoded` overflow
/// - `take_impl` recurses directly into `Struct`, `FixedSizeList`, `Union`, and `RunEndEncoded`.
fn type_needs_take_safety_check(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(_, _) => true,
        DataType::Union(fields, _) => {
            fields.is_empty()
                || fields
                    .iter()
                    .any(|(_, f)| type_needs_take_safety_check(f.data_type()))
        }
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| type_needs_take_safety_check(f.data_type())),
        DataType::FixedSizeList(field, _) => type_needs_take_safety_check(field.data_type()),
        _ => false,
    }
}

/// Returns `true` when `arrow::compute::take` rejects null `indices` for `data_type`.
///
/// Arrow's `take` propagates null indices into `Struct`, non-zero-length `FixedSizeList`,
/// `Union`, and `RunEndEncoded` children, where a non-nullable `RunEndEncoded` or a `Union`
/// without a null-capable arm rejects them even when an enclosing `Struct` or `FixedSizeList`
/// (or outer `parent_nulls`) masks those rows.
fn type_rejects_null_take_indices(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(fields, _) => match fields
            .iter()
            .find(|(_, field)| field.is_nullable() && target_type_can_hold_nulls(field.data_type()))
        {
            Some((_, field)) => type_rejects_null_take_indices(field.data_type()),
            None => true,
        },
        DataType::RunEndEncoded(_, values) => {
            !values.is_nullable() || type_rejects_null_take_indices(values.data_type())
        }
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| type_rejects_null_take_indices(field.data_type())),
        DataType::FixedSizeList(field, size) => {
            *size > 0 && type_rejects_null_take_indices(field.data_type())
        }
        _ => false,
    }
}

fn take_for_schema_evolution(values: &ArrayRef, indices: &dyn Array) -> Result<ArrayRef> {
    if indices.null_count() > 0 && !values.is_empty() {
        if let (Some(_), DataType::Struct(_)) = (
            values.as_any().downcast_ref::<StructArray>(),
            values.data_type(),
        ) && type_rejects_null_take_indices(values.data_type())
        {
            let filled = fill_null_dictionary_keys_with_zero(indices)?;
            let taken = take_for_schema_evolution(values, filled.as_ref())?;
            let taken_struct = taken
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    exec_datafusion_err!("Expected StructArray from take on StructArray")
                })?;
            let combined_nulls = NullBuffer::union(taken_struct.nulls(), indices.nulls());
            return Ok(Arc::new(StructArray::try_new_with_length(
                taken_struct.fields().clone(),
                taken_struct.columns().to_vec(),
                combined_nulls,
                taken_struct.len(),
            )?));
        }
        if let (Some(_), DataType::FixedSizeList(elem_field, _)) = (
            values.as_any().downcast_ref::<FixedSizeListArray>(),
            values.data_type(),
        ) && type_rejects_null_take_indices(values.data_type())
        {
            let filled = fill_null_dictionary_keys_with_zero(indices)?;
            let taken = take_for_schema_evolution(values, filled.as_ref())?;
            let taken_fsl = taken
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "Expected FixedSizeListArray from take on FixedSizeListArray"
                    )
                })?;
            let combined_nulls = NullBuffer::union(taken_fsl.nulls(), indices.nulls());
            return Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(elem_field),
                taken_fsl.value_length(),
                Arc::clone(taken_fsl.values()),
                combined_nulls,
                taken_fsl.len(),
            )?));
        }
    }
    if !indices.is_empty() && type_needs_take_safety_check(values.data_type()) {
        validate_take_safety(values.as_ref(), indices)?;
    }
    Ok(take(values.as_ref(), indices, None)?)
}

fn count_dense_union_arms<T: ArrowPrimitiveType>(
    type_ids: &ScalarBuffer<i8>,
    indices: &PrimitiveArray<T>,
    null_type_id: Option<i8>,
) -> [usize; 128] {
    let mut counts = [0usize; 128];
    for idx in indices.iter() {
        let tid = match idx {
            Some(i) => i.to_usize().and_then(|pos| type_ids.get(pos).copied()),
            None => null_type_id,
        };
        if let Some(tid) = tid
            && let Ok(slot) = usize::try_from(tid)
            && let Some(count) = counts.get_mut(slot)
        {
            *count += 1;
        }
    }
    counts
}

fn validate_take_safety(values: &dyn Array, indices: &dyn Array) -> Result<()> {
    let take_len = indices.len();
    match values.data_type() {
        DataType::Struct(fields) => {
            if let Some(struct_array) = values.as_any().downcast_ref::<StructArray>() {
                for (col, field) in struct_array.columns().iter().zip(fields.iter()) {
                    if type_needs_take_safety_check(field.data_type()) {
                        validate_take_safety(col.as_ref(), indices)?;
                    }
                }
            }
        }
        DataType::Union(fields, mode) => {
            if fields.is_empty() {
                return exec_err!("Cannot take {take_len} elements from an empty union type");
            }
            let Some(union) = values.as_any().downcast_ref::<UnionArray>() else {
                return Ok(());
            };
            let null_type_id = if indices.null_count() > 0 {
                let Some(id) = fields.iter().find_map(|(id, f)| {
                    (f.is_nullable() && target_type_can_hold_nulls(f.data_type())).then_some(id)
                }) else {
                    // Let arrow_select::take emit its standard ComputeError.
                    return Ok(());
                };
                Some(id)
            } else {
                None
            };
            match mode {
                UnionMode::Sparse => {
                    let mut non_null_indices: Option<ArrayRef> = None;
                    for (tid, field) in fields.iter() {
                        if !type_needs_take_safety_check(field.data_type()) {
                            continue;
                        }
                        let child = union.child(tid);
                        if indices.null_count() == 0 || null_type_id == Some(tid) {
                            validate_take_safety(child.as_ref(), indices)?;
                        } else if child.is_empty() {
                            validate_take_type_capacity(field.data_type(), take_len)?;
                        } else {
                            let filled = match non_null_indices.as_ref() {
                                Some(cached) => cached,
                                None => non_null_indices
                                    .insert(fill_null_dictionary_keys_with_zero(indices)?),
                            };
                            validate_take_safety(child.as_ref(), filled.as_ref())?;
                        }
                    }
                }
                UnionMode::Dense => {
                    let arm_counts = downcast_integer_array! {
                        indices => count_dense_union_arms(union.type_ids(), indices, null_type_id),
                        other => return exec_err!("Unsupported take index type: {other}"),
                    };
                    for (tid, field) in fields.iter() {
                        let count = usize::try_from(tid)
                            .ok()
                            .and_then(|slot| arm_counts.get(slot).copied())
                            .unwrap_or(0);
                        if count > 0 && type_needs_take_safety_check(field.data_type()) {
                            validate_take_type_capacity(field.data_type(), count)?;
                        }
                    }
                }
            }
        }
        other => validate_take_type_capacity(other, take_len)?,
    }
    Ok(())
}

fn validate_take_type_capacity(data_type: &DataType, take_len: usize) -> Result<()> {
    match data_type {
        DataType::RunEndEncoded(run_ends, inner_values) => {
            check_run_end_capacity(take_len, run_ends.data_type())?;
            if type_needs_take_safety_check(inner_values.data_type()) {
                validate_take_type_capacity(inner_values.data_type(), take_len)?;
            }
        }
        DataType::Struct(fields) => {
            for field in fields {
                if type_needs_take_safety_check(field.data_type()) {
                    validate_take_type_capacity(field.data_type(), take_len)?;
                }
            }
        }
        DataType::FixedSizeList(field, size) => {
            let size_usize = usize::try_from(*size).map_err(|_| {
                exec_datafusion_err!("FixedSizeList size {size} cannot be negative")
            })?;
            let child_len = take_len
                .checked_mul(size_usize)
                .ok_or_else(|| exec_datafusion_err!("FixedSizeList take length overflow"))?;
            if child_len > 0 && type_needs_take_safety_check(field.data_type()) {
                validate_take_type_capacity(field.data_type(), child_len)?;
            }
        }
        DataType::Union(fields, _) => {
            if fields.is_empty() {
                return exec_err!("Cannot take {take_len} elements from an empty union type");
            }
            for (_, field) in fields.iter() {
                if type_needs_take_safety_check(field.data_type()) {
                    validate_take_type_capacity(field.data_type(), take_len)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn new_null_array_for_schema_evolution(
    data_type: &DataType,
    len: usize,
    allow_non_nullable_leaf: bool,
) -> Result<ArrayRef> {
    match data_type {
        DataType::Union(fields, mode) => {
            if fields.is_empty() {
                if len > 0 {
                    return exec_err!(
                        "Cannot construct null array for empty union type of length {len}"
                    );
                }
                return Ok(new_null_array(data_type, 0));
            }
            if len == 0 {
                let type_ids = ScalarBuffer::from(Vec::<i8>::new());
                let offsets =
                    (*mode == UnionMode::Dense).then(|| ScalarBuffer::from(Vec::<i32>::new()));
                let children = fields
                    .iter()
                    .map(|(_, f)| new_null_array_for_schema_evolution(f.data_type(), 0, true))
                    .collect::<Result<Vec<_>>>()?;
                return Ok(Arc::new(UnionArray::try_new(
                    fields.clone(),
                    type_ids,
                    offsets,
                    children,
                )?));
            }
            let null_type_id = if let Some((id, _)) = fields
                .iter()
                .find(|(_, f)| f.is_nullable() && target_type_can_hold_nulls(f.data_type()))
            {
                id
            } else if allow_non_nullable_leaf {
                fields.iter().next().map(|(id, _)| id).ok_or_else(|| {
                    exec_datafusion_err!(
                        "Cannot construct null array for empty union type of length {len}"
                    )
                })?
            } else {
                return exec_err!("Union type has no nullable field to hold null values");
            };
            let type_ids = ScalarBuffer::from(vec![null_type_id; len]);
            let (offsets, children) = match mode {
                UnionMode::Sparse => {
                    let children = fields
                        .iter()
                        .map(|(id, f)| {
                            new_null_array_for_schema_evolution(
                                f.data_type(),
                                len,
                                id != null_type_id || allow_non_nullable_leaf,
                            )
                        })
                        .collect::<Result<Vec<_>>>()?;
                    (None, children)
                }
                UnionMode::Dense => {
                    let offsets = Some(ScalarBuffer::from(vec![0_i32; len]));
                    let children = fields
                        .iter()
                        .map(|(id, f)| {
                            let child_len = usize::from(id == null_type_id);
                            new_null_array_for_schema_evolution(
                                f.data_type(),
                                child_len,
                                id != null_type_id || allow_non_nullable_leaf,
                            )
                        })
                        .collect::<Result<Vec<_>>>()?;
                    (offsets, children)
                }
            };
            Ok(Arc::new(UnionArray::try_new(
                fields.clone(),
                type_ids,
                offsets,
                children,
            )?))
        }
        DataType::RunEndEncoded(run_ends, values) => {
            if !allow_non_nullable_leaf
                && len > 0
                && (!values.is_nullable() || !target_type_can_hold_nulls(values.data_type()))
            {
                return exec_err!(
                    "RunEndEncoded values field '{}' is declared as non-nullable but contains null values",
                    values.name()
                );
            }
            if len == 0 {
                let run_ends_array: ArrayRef = match run_ends.data_type() {
                    DataType::Int16 => Arc::new(PrimitiveArray::<Int16Type>::from_iter_values([])),
                    DataType::Int32 => Arc::new(PrimitiveArray::<Int32Type>::from_iter_values([])),
                    DataType::Int64 => Arc::new(PrimitiveArray::<Int64Type>::from_iter_values([])),
                    other => {
                        return exec_err!("Unsupported RunEndEncoded index type: {other}");
                    }
                };
                let values_array =
                    new_null_array_for_schema_evolution(values.data_type(), 0, true)?;
                let data = ArrayData::builder(data_type.clone())
                    .len(0)
                    .child_data(vec![run_ends_array.to_data(), values_array.to_data()])
                    .build()?;
                return Ok(make_array(data));
            }
            check_run_end_capacity(len, run_ends.data_type())?;
            let run_ends_array: ArrayRef = match run_ends.data_type() {
                DataType::Int16 => {
                    Arc::new(PrimitiveArray::<Int16Type>::from_iter_values([len as i16]))
                }
                DataType::Int32 => {
                    Arc::new(PrimitiveArray::<Int32Type>::from_iter_values([len as i32]))
                }
                DataType::Int64 => {
                    Arc::new(PrimitiveArray::<Int64Type>::from_iter_values([len as i64]))
                }
                other => {
                    return exec_err!("Unsupported RunEndEncoded index type: {other}");
                }
            };
            let values_array = new_null_array_for_schema_evolution(
                values.data_type(),
                1,
                allow_non_nullable_leaf,
            )?;
            let data = ArrayData::builder(data_type.clone())
                .len(len)
                .child_data(vec![run_ends_array.to_data(), values_array.to_data()])
                .build()?;
            Ok(make_array(data))
        }
        DataType::Struct(fields) => {
            let children = fields
                .iter()
                .map(|f| new_null_array_for_schema_evolution(f.data_type(), len, true))
                .collect::<Result<Vec<_>>>()?;
            let nulls = (len > 0).then(|| NullBuffer::new_null(len));
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                children,
                nulls,
                len,
            )?))
        }
        DataType::FixedSizeList(field, size) => {
            let size_usize = usize::try_from(*size).map_err(|_| {
                exec_datafusion_err!("FixedSizeList size {size} cannot be negative")
            })?;
            let child_len = len
                .checked_mul(size_usize)
                .ok_or_else(|| exec_datafusion_err!("FixedSizeList null array length overflow"))?;
            let values = new_null_array_for_schema_evolution(field.data_type(), child_len, true)?;
            let nulls = (len > 0).then(|| NullBuffer::new_null(len));
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                *size,
                values,
                nulls,
                len,
            )?))
        }
        _ => Ok(new_null_array(data_type, len)),
    }
}

fn cast_array_with_schema_evolution_inner(
    source: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    // 1. Null source
    if source.data_type() == &DataType::Null {
        let has_active_rows =
            !source.is_empty() && parent_nulls.is_none_or(|mask| mask.null_count() < mask.len());
        return new_null_array_for_schema_evolution(
            target_field.data_type(),
            source.len(),
            !has_active_rows,
        );
    }

    // 2. Same DataType
    if source.data_type() == target_field.data_type() {
        if type_needs_same_type_nullability_check(target_field.data_type()) {
            validate_same_type_unchecked_nullability(
                source,
                target_field.data_type(),
                target_field.name(),
                parent_nulls,
            )?;
        }
        return truncate_array_time_to_field(source, target_field);
    }

    // 3. Variant storage
    if is_variant_arrow_field(target_field) && is_variant_storage_type(source.data_type()) {
        return cast_variant_array_with_schema_evolution(
            source,
            target_field,
            parent_nulls,
            cast_options,
        );
    }

    // 4. Target::RunEndEncoded (REE -> REE and Non-REE incl. Dict -> REE)
    if let DataType::RunEndEncoded(target_run_ends, target_values) = target_field.data_type() {
        return cast_run_end_encoded_array_with_schema_evolution(
            source,
            source_field,
            target_field,
            target_run_ends,
            target_values,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        );
    }

    // 5. Source::RunEndEncoded (Target is non-REE; includes REE -> Dict)
    if let DataType::RunEndEncoded(source_run_ends, source_values) = source.data_type() {
        return cast_from_run_end_encoded_with_schema_evolution(
            source,
            source_run_ends,
            source_values,
            target_field,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        );
    }

    // 6. Target::Dictionary (neither is REE; handles Dict -> Dict and Non-Dict -> Dict)
    if matches!(target_field.data_type(), DataType::Dictionary(_, _)) {
        return cast_dictionary_array_with_schema_evolution(
            source,
            source_field,
            target_field,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        );
    }

    // 7. Source::Dictionary (Target is non-Dict and non-REE; preserves Strict primitive fast path)
    if let DataType::Dictionary(_, source_val) = source.data_type()
        && (target_field.data_type().is_nested()
            || cast_mode != SchemaEvolutionCastMode::Strict
            || !can_cast_types(source.data_type(), target_field.data_type()))
    {
        return cast_from_dictionary_with_schema_evolution(
            source,
            source_field,
            source_val.as_ref(),
            target_field,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        );
    }

    // 8. Parquet special casts & RelaxedTimezone timestamps

    if cast_mode == SchemaEvolutionCastMode::Parquet
        && let Some(width) =
            source_field.and_then(|field| fixed_decimal_byte_width(field, target_field.data_type()))
    {
        return fixed_decimal_bytes(source, width, target_field.data_type());
    }

    if cast_mode == SchemaEvolutionCastMode::Parquet
        && source.data_type().is_decimal()
        && is_parquet_integer_target(target_field.data_type())
    {
        let integer = parquet_unscaled_integer(source, target_field.data_type())?;
        return cast_array_with_schema_evolution_inner(
            &integer,
            None,
            target_field,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        );
    }

    let storage;
    let source = if cast_mode == SchemaEvolutionCastMode::Parquet
        && let Some(ty) =
            parquet_temporal_storage_cast(source.data_type(), target_field.data_type())
    {
        storage = if parquet_integer_cast_wraps(source.data_type(), &ty) {
            cast_parquet_integer(source.as_ref(), &ty)?
        } else {
            cast_with_options(source, &ty, cast_options)?
        };
        &storage
    } else {
        source
    };

    if cast_mode == SchemaEvolutionCastMode::Parquet
        && parquet_integer_cast_wraps(source.data_type(), target_field.data_type())
    {
        return cast_parquet_integer(source.as_ref(), target_field.data_type());
    }

    if matches!(
        cast_mode,
        SchemaEvolutionCastMode::RelaxedTimezone | SchemaEvolutionCastMode::Parquet
    ) && let (DataType::Timestamp(source_unit, _), DataType::Timestamp(target_unit, _)) =
        (source.data_type(), target_field.data_type())
    {
        // Parquet timestamp readers preserve the stored epoch ticks across timezone families.
        let source_without_timezone = DataType::Timestamp(*source_unit, None);
        let source = cast_array_recursively(source, &source_without_timezone)?;
        let target_without_timezone = DataType::Timestamp(*target_unit, None);
        let scaled = cast_with_options(&source, &target_without_timezone, cast_options)?;
        return cast_array_recursively(&scaled, target_field.data_type());
    }

    let element_field = match source.data_type() {
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _)
        | DataType::ListView(element)
        | DataType::LargeListView(element) => Some(element.as_ref()),
        _ => None,
    };

    // 9. Structural targets & 10. Leaf fallback
    match target_field.data_type() {
        DataType::Struct(target_fields) => cast_struct_array_with_schema_evolution(
            source,
            target_field.name(),
            target_fields,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        DataType::List(target_elem) => cast_list_array_with_schema_evolution::<i32>(
            source,
            element_field,
            target_field.name(),
            target_elem,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        DataType::LargeList(target_elem) => cast_list_array_with_schema_evolution::<i64>(
            source,
            element_field,
            target_field.name(),
            target_elem,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        DataType::FixedSizeList(target_elem, target_len) => {
            let Some(source_list) = source.as_any().downcast_ref::<FixedSizeListArray>() else {
                return exec_err!(
                    "Cannot cast column of type {} to fixed size list type. Source must be a fixed size list to cast to fixed size list.",
                    source.data_type()
                );
            };
            let source_len = source_list.value_length();
            if &source_len != target_len {
                return exec_err!(
                    "Cannot cast fixed size list with length {} to length {}",
                    source_len,
                    target_len
                );
            }
            let effective_nulls = NullBuffer::union(parent_nulls, source_list.nulls());
            let expanded_nulls = effective_nulls
                .as_ref()
                .map(|nulls| nulls.expand(*target_len as usize));
            let casted_values = cast_array_with_schema_evolution_inner(
                source_list.values(),
                element_field,
                target_elem.as_ref(),
                expanded_nulls.as_ref(),
                cast_options,
                matching,
                cast_mode,
            )?;
            validate_child_field_logical_nullability(
                &casted_values,
                target_elem.as_ref(),
                target_field.name(),
                expanded_nulls.as_ref(),
            )?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(target_elem),
                *target_len,
                casted_values,
                effective_nulls,
                source_list.len(),
            )?))
        }
        DataType::ListView(target_elem) => cast_list_view_array_with_schema_evolution::<i32>(
            source,
            element_field,
            target_field,
            target_elem,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        DataType::LargeListView(target_elem) => cast_list_view_array_with_schema_evolution::<i64>(
            source,
            element_field,
            target_field,
            target_elem,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        DataType::Union(target_fields, target_mode) => cast_union_array_with_schema_evolution(
            source,
            target_field,
            target_fields,
            *target_mode,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        DataType::Map(target_entries, ordered) => cast_map_array_with_schema_evolution(
            source,
            target_field.name(),
            target_entries,
            *ordered,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        _ => {
            let casted = cast_with_options(source, target_field.data_type(), cast_options)?;
            truncate_array_time_to_field(&casted, target_field)
        }
    }
}

fn prepare_list_values_and_offsets<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    values: &ArrayRef,
    effective_nulls: Option<&NullBuffer>,
    needs_null_cleanup: bool,
) -> Result<(ArrayRef, OffsetBuffer<O>)> {
    let len = offsets.len().saturating_sub(1);
    if len == 0 {
        if values.is_empty() && offsets[0].as_usize() == 0 {
            return Ok((Arc::clone(values), offsets.clone()));
        }
        return Ok((values.slice(0, 0), OffsetBuffer::new_empty()));
    }

    let start = offsets[0].as_usize();
    let end = offsets[len].as_usize();
    let has_non_empty_null_row = needs_null_cleanup
        && effective_nulls.is_some_and(|nulls| {
            nulls.null_count() > 0
                && offsets
                    .windows(2)
                    .enumerate()
                    .any(|(i, window)| nulls.is_null(i) && window[0] < window[1])
        });

    if !has_non_empty_null_row {
        if start == 0 && end == values.len() {
            return Ok((Arc::clone(values), offsets.clone()));
        }
        let sliced_values = values.slice(start, end - start);
        let start_offset = offsets[0];
        let rebased = OffsetBuffer::new(ScalarBuffer::from_iter(
            offsets.iter().map(|&offset| offset - start_offset),
        ));
        return Ok((sliced_values, rebased));
    }

    let mut slices = Vec::new();
    let mut new_offsets = Vec::with_capacity(len + 1);
    let mut acc = O::usize_as(0);
    new_offsets.push(acc);
    for (i, window) in offsets.windows(2).enumerate() {
        let is_valid = effective_nulls.is_none_or(|nulls| nulls.is_valid(i));
        if is_valid && window[0] < window[1] {
            let slice_start = window[0].as_usize();
            let slice_len = (window[1] - window[0]).as_usize();
            slices.push(values.slice(slice_start, slice_len));
            acc += window[1] - window[0];
        }
        new_offsets.push(acc);
    }
    let compacted = concat_array_slices(values, slices)?;
    Ok((
        compacted,
        OffsetBuffer::new(ScalarBuffer::from(new_offsets)),
    ))
}

fn concat_array_slices(template: &ArrayRef, mut slices: Vec<ArrayRef>) -> Result<ArrayRef> {
    match slices.len() {
        0 => Ok(template.slice(0, 0)),
        1 => Ok(slices.swap_remove(0)),
        _ => {
            let refs: Vec<&dyn Array> = slices.iter().map(AsRef::as_ref).collect();
            Ok(concat(&refs)?)
        }
    }
}

fn max_offset_for<O: OffsetSizeTrait>() -> usize {
    if O::IS_LARGE {
        i64::MAX as usize
    } else {
        i32::MAX as usize
    }
}

fn offset_overflow_err(value: usize) -> DataFusionError {
    datafusion::arrow::error::ArrowError::ComputeError(format!(
        "Offset overflow: {value} exceeds offset type capacity"
    ))
    .into()
}

fn convert_offset_buffer<SrcO: OffsetSizeTrait, DstO: OffsetSizeTrait>(
    offsets: &OffsetBuffer<SrcO>,
) -> Result<OffsetBuffer<DstO>> {
    Ok(OffsetBuffer::new(convert_scalar_offsets(offsets.inner())?))
}

fn convert_scalar_offsets<SrcO: OffsetSizeTrait, DstO: OffsetSizeTrait>(
    values: &ScalarBuffer<SrcO>,
) -> Result<ScalarBuffer<DstO>> {
    let max_offset = max_offset_for::<DstO>();
    let mut converted = Vec::with_capacity(values.len());
    for value in values.iter() {
        let v = value.as_usize();
        if v > max_offset {
            return Err(offset_overflow_err(v));
        }
        converted.push(DstO::usize_as(v));
    }
    Ok(ScalarBuffer::from(converted))
}

fn list_view_to_list_values_and_offsets<SrcO: OffsetSizeTrait, DstO: OffsetSizeTrait>(
    offsets: &ScalarBuffer<SrcO>,
    sizes: &ScalarBuffer<SrcO>,
    values: &ArrayRef,
    effective_nulls: Option<&NullBuffer>,
) -> Result<(ArrayRef, OffsetBuffer<DstO>)> {
    let len = offsets.len();
    if len == 0 {
        return Ok((values.slice(0, 0), OffsetBuffer::new_empty()));
    }
    let max_offset = max_offset_for::<DstO>();
    let mut min_start = usize::MAX;
    let mut max_end = 0usize;
    let mut expected_next = 0usize;
    let mut has_valid_non_empty = false;
    let mut contiguous = true;
    for i in 0..len {
        let size = sizes[i].as_usize();
        if size == 0 || effective_nulls.is_some_and(|n| n.is_null(i)) {
            continue;
        }
        let off = offsets[i].as_usize();
        let end = off
            .checked_add(size)
            .ok_or_else(|| exec_datafusion_err!("ListView offset + size overflow at row {i}"))?;
        if !has_valid_non_empty {
            has_valid_non_empty = true;
            min_start = off;
            max_end = end;
            expected_next = end;
        } else {
            if off != expected_next {
                contiguous = false;
            }
            min_start = min_start.min(off);
            max_end = max_end.max(end);
            expected_next = end;
        }
    }
    if !has_valid_non_empty {
        return Ok((
            values.slice(0, 0),
            OffsetBuffer::new(ScalarBuffer::from(vec![DstO::usize_as(0); len + 1])),
        ));
    }
    if contiguous {
        let span = max_end - min_start;
        if span > max_offset {
            return Err(offset_overflow_err(span));
        }
        let sliced_values = if min_start == 0 && max_end == values.len() {
            Arc::clone(values)
        } else {
            values.slice(min_start, span)
        };
        let mut new_offsets = Vec::with_capacity(len + 1);
        let mut acc = 0usize;
        new_offsets.push(DstO::usize_as(0));
        for i in 0..len {
            let size = sizes[i].as_usize();
            if size > 0 && effective_nulls.is_none_or(|n| n.is_valid(i)) {
                acc += size;
            }
            new_offsets.push(DstO::usize_as(acc));
        }
        return Ok((
            sliced_values,
            OffsetBuffer::new(ScalarBuffer::from(new_offsets)),
        ));
    }
    let mut slices = Vec::new();
    let mut new_offsets = Vec::with_capacity(len + 1);
    let mut acc = 0usize;
    new_offsets.push(DstO::usize_as(0));
    for i in 0..len {
        let size = sizes[i].as_usize();
        if size > 0 && effective_nulls.is_none_or(|n| n.is_valid(i)) {
            let next_acc = acc
                .checked_add(size)
                .ok_or_else(|| exec_datafusion_err!("List offset overflow"))?;
            if next_acc > max_offset {
                return Err(offset_overflow_err(next_acc));
            }
            slices.push(values.slice(offsets[i].as_usize(), size));
            acc = next_acc;
        }
        new_offsets.push(DstO::usize_as(acc));
    }
    let compacted = concat_array_slices(values, slices)?;
    Ok((
        compacted,
        OffsetBuffer::new(ScalarBuffer::from(new_offsets)),
    ))
}

fn extract_list_values_and_offsets<O: OffsetSizeTrait>(
    source: &ArrayRef,
    parent_nulls: Option<&NullBuffer>,
    needs_null_cleanup: bool,
) -> Result<(ArrayRef, OffsetBuffer<O>, Option<NullBuffer>)> {
    if let Some(source_list) = source.as_any().downcast_ref::<GenericListArray<O>>() {
        let effective_nulls = NullBuffer::union(parent_nulls, source_list.nulls());
        let (values, offsets) = prepare_list_values_and_offsets(
            source_list.offsets(),
            source_list.values(),
            effective_nulls.as_ref(),
            needs_null_cleanup,
        )?;
        return Ok((values, offsets, effective_nulls));
    }
    if let Some(source_list) = source.as_any().downcast_ref::<ListArray>() {
        let effective_nulls = NullBuffer::union(parent_nulls, source_list.nulls());
        let (values, offsets) = prepare_list_values_and_offsets(
            source_list.offsets(),
            source_list.values(),
            effective_nulls.as_ref(),
            needs_null_cleanup,
        )?;
        return Ok((values, convert_offset_buffer(&offsets)?, effective_nulls));
    }
    if let Some(source_list) = source.as_any().downcast_ref::<LargeListArray>() {
        let effective_nulls = NullBuffer::union(parent_nulls, source_list.nulls());
        let (values, offsets) = prepare_list_values_and_offsets(
            source_list.offsets(),
            source_list.values(),
            effective_nulls.as_ref(),
            needs_null_cleanup,
        )?;
        return Ok((values, convert_offset_buffer(&offsets)?, effective_nulls));
    }
    if let Some(fsl) = source.as_any().downcast_ref::<FixedSizeListArray>() {
        let effective_nulls = NullBuffer::union(parent_nulls, fsl.nulls());
        let size = usize::try_from(fsl.value_length()).map_err(|_| {
            exec_datafusion_err!(
                "FixedSizeList size {} cannot be negative",
                fsl.value_length()
            )
        })?;
        let len = fsl.len();
        let max_offset = max_offset_for::<O>();
        let values = fsl.values();
        let has_null_rows = needs_null_cleanup
            && size > 0
            && effective_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
        if !has_null_rows {
            let total = len
                .checked_mul(size)
                .ok_or_else(|| exec_datafusion_err!("List offset overflow"))?;
            if total > max_offset {
                return Err(offset_overflow_err(total));
            }
            let mut offsets = Vec::with_capacity(len + 1);
            for i in 0..=len {
                offsets.push(O::usize_as(i * size));
            }
            return Ok((
                Arc::clone(values),
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                effective_nulls,
            ));
        }
        let mut slices = Vec::new();
        let mut new_offsets = Vec::with_capacity(len + 1);
        let mut acc = 0usize;
        new_offsets.push(O::usize_as(0));
        for i in 0..len {
            if effective_nulls.as_ref().is_none_or(|n| n.is_valid(i)) {
                let next_acc = acc
                    .checked_add(size)
                    .ok_or_else(|| exec_datafusion_err!("List offset overflow"))?;
                if next_acc > max_offset {
                    return Err(offset_overflow_err(next_acc));
                }
                slices.push(values.slice(i * size, size));
                acc = next_acc;
            }
            new_offsets.push(O::usize_as(acc));
        }
        let compacted = concat_array_slices(values, slices)?;
        return Ok((
            compacted,
            OffsetBuffer::new(ScalarBuffer::from(new_offsets)),
            effective_nulls,
        ));
    }
    if let Some(lv) = source.as_any().downcast_ref::<GenericListViewArray<i32>>() {
        let effective_nulls = NullBuffer::union(parent_nulls, lv.nulls());
        let (values, offsets) = list_view_to_list_values_and_offsets::<i32, O>(
            lv.offsets(),
            lv.sizes(),
            lv.values(),
            effective_nulls.as_ref(),
        )?;
        return Ok((values, offsets, effective_nulls));
    }
    if let Some(llv) = source.as_any().downcast_ref::<GenericListViewArray<i64>>() {
        let effective_nulls = NullBuffer::union(parent_nulls, llv.nulls());
        let (values, offsets) = list_view_to_list_values_and_offsets::<i64, O>(
            llv.offsets(),
            llv.sizes(),
            llv.values(),
            effective_nulls.as_ref(),
        )?;
        return Ok((values, offsets, effective_nulls));
    }
    let kind = if O::IS_LARGE { "large list" } else { "list" };
    exec_err!(
        "Cannot cast column of type {} to {kind} type. Source must be a {kind} to cast to {kind}.",
        source.data_type()
    )
}

fn cast_list_array_with_schema_evolution<O: OffsetSizeTrait>(
    source: &ArrayRef,
    source_elem: Option<&Field>,
    column_name: &str,
    target_elem: &Arc<Field>,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    let (prepared_values, prepared_offsets, effective_nulls) = extract_list_values_and_offsets::<O>(
        source,
        parent_nulls,
        field_has_non_nullable_constraint(target_elem),
    )?;
    let casted_values = cast_array_with_schema_evolution_inner(
        &prepared_values,
        source_elem,
        target_elem.as_ref(),
        None,
        cast_options,
        matching,
        cast_mode,
    )?;
    validate_child_field_logical_nullability(
        &casted_values,
        target_elem.as_ref(),
        column_name,
        None,
    )?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        prepared_offsets,
        casted_values,
        effective_nulls,
    )?))
}

enum ActiveListViewCoverage {
    /// No active non-empty rows exist.
    Empty,
    /// Active elements cover the entire contiguous span `[start..end)` with no uncovered gaps.
    Contiguous { start: usize, end: usize },
    /// Active elements cover disjoint sorted non-adjacent intervals within `[min_start..max_end)`.
    Gapped {
        min_start: usize,
        max_end: usize,
        intervals: Vec<(usize, usize)>,
    },
}

fn compute_list_view_coverage<O: OffsetSizeTrait>(
    offsets: &ScalarBuffer<O>,
    sizes: &ScalarBuffer<O>,
    values_len: usize,
    effective_nulls: Option<&NullBuffer>,
) -> Result<(ActiveListViewCoverage, bool)> {
    let len = offsets.len();
    let mut single: Option<(usize, usize)> = None;
    let mut intervals: Option<Vec<(usize, usize)>> = None;
    let mut has_null_nonzero = false;

    for i in 0..len {
        let size = sizes[i].as_usize();
        if size == 0 {
            continue;
        }
        if effective_nulls.is_some_and(|nulls| nulls.is_null(i)) {
            has_null_nonzero = true;
            continue;
        }
        let off = offsets[i].as_usize();
        let end = off
            .checked_add(size)
            .ok_or_else(|| exec_datafusion_err!("ListView offset + size overflow at row {i}"))?;
        if end > values_len {
            return exec_err!(
                "ListView slice [{off}..{end}) exceeds values length {values_len} at row {i}"
            );
        }
        if let Some(ref mut vec) = intervals {
            vec.push((off, end));
        } else if let Some((cur_start, cur_end)) = single {
            if off <= cur_end && end >= cur_start {
                single = Some((cur_start.min(off), cur_end.max(end)));
            } else {
                intervals = Some(vec![(cur_start, cur_end), (off, end)]);
            }
        } else {
            single = Some((off, end));
        }
    }

    let coverage = if let Some(mut vec) = intervals {
        vec.sort_unstable_by_key(|&(start, _)| start);
        let mut merged: Vec<(usize, usize)> = Vec::with_capacity(vec.len());
        for (start, end) in vec {
            if let Some(last) = merged.last_mut()
                && start <= last.1
            {
                last.1 = last.1.max(end);
            } else {
                merged.push((start, end));
            }
        }
        if merged.len() == 1 {
            ActiveListViewCoverage::Contiguous {
                start: merged[0].0,
                end: merged[0].1,
            }
        } else {
            let min_start = merged[0].0;
            let max_end = merged[merged.len() - 1].1;
            ActiveListViewCoverage::Gapped {
                min_start,
                max_end,
                intervals: merged,
            }
        }
    } else if let Some((start, end)) = single {
        ActiveListViewCoverage::Contiguous { start, end }
    } else {
        ActiveListViewCoverage::Empty
    };

    Ok((coverage, has_null_nonzero))
}

fn build_active_mask_from_intervals(
    min_start: usize,
    max_end: usize,
    intervals: &[(usize, usize)],
) -> NullBuffer {
    let mut builder = BooleanBufferBuilder::new(max_end - min_start);
    let mut cursor = min_start;
    for &(start, end) in intervals {
        if start > cursor {
            builder.append_n(start - cursor, false);
        }
        builder.append_n(end - start, true);
        cursor = end;
    }
    NullBuffer::new(builder.finish())
}

fn rebase_list_view_offsets_and_sizes<O: OffsetSizeTrait>(
    offsets: &ScalarBuffer<O>,
    sizes: &ScalarBuffer<O>,
    min_start: usize,
    effective_nulls: Option<&NullBuffer>,
) -> (ScalarBuffer<O>, ScalarBuffer<O>) {
    let len = offsets.len();
    let min_start_o = O::usize_as(min_start);
    let mut new_offsets = Vec::with_capacity(len);
    let mut new_sizes = Vec::with_capacity(len);
    for i in 0..len {
        let size = sizes[i];
        let is_valid = effective_nulls.is_none_or(|nulls| nulls.is_valid(i));
        if !is_valid || size.as_usize() == 0 {
            new_offsets.push(O::usize_as(0));
            new_sizes.push(O::usize_as(0));
        } else {
            new_offsets.push(offsets[i] - min_start_o);
            new_sizes.push(size);
        }
    }
    (
        ScalarBuffer::from(new_offsets),
        ScalarBuffer::from(new_sizes),
    )
}

fn prepare_list_view_values_and_offsets<O: OffsetSizeTrait>(
    offsets: &ScalarBuffer<O>,
    sizes: &ScalarBuffer<O>,
    values: &ArrayRef,
    effective_nulls: Option<&NullBuffer>,
    needs_null_cleanup: bool,
) -> Result<(ArrayRef, ScalarBuffer<O>, ScalarBuffer<O>)> {
    let len = offsets.len();
    let (coverage, has_null_nonzero) =
        compute_list_view_coverage(offsets, sizes, values.len(), effective_nulls)?;

    match coverage {
        ActiveListViewCoverage::Empty => {
            if values.is_empty() && !has_null_nonzero {
                return Ok((Arc::clone(values), offsets.clone(), sizes.clone()));
            }
            let zeros = ScalarBuffer::from(vec![O::usize_as(0); len]);
            Ok((values.slice(0, 0), zeros.clone(), zeros))
        }
        ActiveListViewCoverage::Contiguous { start, end } => {
            if !has_null_nonzero && start == 0 && end == values.len() {
                return Ok((Arc::clone(values), offsets.clone(), sizes.clone()));
            }
            let sliced_values = values.slice(start, end - start);
            let (new_offsets, new_sizes) =
                rebase_list_view_offsets_and_sizes(offsets, sizes, start, effective_nulls);
            Ok((sliced_values, new_offsets, new_sizes))
        }
        ActiveListViewCoverage::Gapped {
            min_start,
            max_end,
            intervals,
        } => {
            if !needs_null_cleanup {
                if !has_null_nonzero && min_start == 0 && max_end == values.len() {
                    return Ok((Arc::clone(values), offsets.clone(), sizes.clone()));
                }
                let sliced_values = values.slice(min_start, max_end - min_start);
                let (new_offsets, new_sizes) =
                    rebase_list_view_offsets_and_sizes(offsets, sizes, min_start, effective_nulls);
                return Ok((sliced_values, new_offsets, new_sizes));
            }
            // Compact only the disjoint active intervals so overlapping rows keep sharing
            // backing values without duplicating elements or overflowing offset capacity.
            let mut slices = Vec::with_capacity(intervals.len());
            let mut interval_new_starts = Vec::with_capacity(intervals.len());
            let mut acc = 0usize;
            for &(start, end) in &intervals {
                interval_new_starts.push(acc);
                slices.push(values.slice(start, end - start));
                acc += end - start;
            }
            let compacted = concat_array_slices(values, slices)?;
            let mut new_offsets = Vec::with_capacity(len);
            let mut new_sizes = Vec::with_capacity(len);
            for i in 0..len {
                let size = sizes[i];
                let size_usize = size.as_usize();
                let is_valid = effective_nulls.is_none_or(|nulls| nulls.is_valid(i));
                if is_valid && size_usize > 0 {
                    let off = offsets[i].as_usize();
                    let idx = intervals
                        .partition_point(|&(start, _)| start <= off)
                        .saturating_sub(1);
                    let remapped = interval_new_starts[idx] + (off - intervals[idx].0);
                    new_offsets.push(O::usize_as(remapped));
                    new_sizes.push(size);
                } else {
                    new_offsets.push(O::usize_as(0));
                    new_sizes.push(O::usize_as(0));
                }
            }
            Ok((
                compacted,
                ScalarBuffer::from(new_offsets),
                ScalarBuffer::from(new_sizes),
            ))
        }
    }
}

struct ExtractedListView<O: OffsetSizeTrait> {
    values: ArrayRef,
    offsets: ScalarBuffer<O>,
    sizes: ScalarBuffer<O>,
    nulls: Option<NullBuffer>,
}

fn extract_list_view_values_and_offsets<O: OffsetSizeTrait>(
    source: &ArrayRef,
    parent_nulls: Option<&NullBuffer>,
    needs_null_cleanup: bool,
) -> Result<Option<ExtractedListView<O>>> {
    if let Some(source_list) = source.as_any().downcast_ref::<GenericListViewArray<O>>() {
        let nulls = NullBuffer::union(parent_nulls, source_list.nulls());
        let (values, offsets, sizes) = prepare_list_view_values_and_offsets(
            source_list.offsets(),
            source_list.sizes(),
            source_list.values(),
            nulls.as_ref(),
            needs_null_cleanup,
        )?;
        return Ok(Some(ExtractedListView {
            values,
            offsets,
            sizes,
            nulls,
        }));
    }
    if let Some(source_list) = source.as_any().downcast_ref::<GenericListViewArray<i32>>() {
        let nulls = NullBuffer::union(parent_nulls, source_list.nulls());
        let (values, offsets, sizes) = prepare_list_view_values_and_offsets(
            source_list.offsets(),
            source_list.sizes(),
            source_list.values(),
            nulls.as_ref(),
            needs_null_cleanup,
        )?;
        return Ok(Some(ExtractedListView {
            values,
            offsets: convert_scalar_offsets(&offsets)?,
            sizes: convert_scalar_offsets(&sizes)?,
            nulls,
        }));
    }
    if let Some(source_list) = source.as_any().downcast_ref::<GenericListViewArray<i64>>() {
        let nulls = NullBuffer::union(parent_nulls, source_list.nulls());
        let (values, offsets, sizes) = prepare_list_view_values_and_offsets(
            source_list.offsets(),
            source_list.sizes(),
            source_list.values(),
            nulls.as_ref(),
            needs_null_cleanup,
        )?;
        return Ok(Some(ExtractedListView {
            values,
            offsets: convert_scalar_offsets(&offsets)?,
            sizes: convert_scalar_offsets(&sizes)?,
            nulls,
        }));
    }
    if matches!(
        source.data_type(),
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
    ) {
        let (values, offsets, nulls) =
            extract_list_values_and_offsets::<O>(source, parent_nulls, needs_null_cleanup)?;
        let len = offsets.len().saturating_sub(1);
        let lv_offsets = offsets.inner().slice(0, len);
        let lv_sizes = ScalarBuffer::from_iter(offsets.windows(2).map(|w| w[1] - w[0]));
        return Ok(Some(ExtractedListView {
            values,
            offsets: lv_offsets,
            sizes: lv_sizes,
            nulls,
        }));
    }
    Ok(None)
}

fn cast_list_view_array_with_schema_evolution<O: OffsetSizeTrait>(
    source: &ArrayRef,
    source_elem: Option<&Field>,
    target_field: &Field,
    target_elem: &Arc<Field>,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    let Some(ExtractedListView {
        values: prepared_values,
        offsets: prepared_offsets,
        sizes: prepared_sizes,
        nulls: effective_nulls,
    }) = extract_list_view_values_and_offsets::<O>(
        source,
        parent_nulls,
        field_has_non_nullable_constraint(target_elem),
    )?
    else {
        return Ok(cast_with_options(
            source,
            target_field.data_type(),
            cast_options,
        )?);
    };
    let casted_values = cast_array_with_schema_evolution_inner(
        &prepared_values,
        source_elem,
        target_elem.as_ref(),
        None,
        cast_options,
        matching,
        cast_mode,
    )?;
    validate_child_field_logical_nullability(
        &casted_values,
        target_elem.as_ref(),
        target_field.name(),
        None,
    )?;
    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        Arc::clone(target_elem),
        prepared_offsets,
        prepared_sizes,
        casted_values,
        effective_nulls,
    )?))
}

fn union_child_active_mask(
    union: &UnionArray,
    type_id: i8,
    child_len: usize,
    parent_nulls: Option<&NullBuffer>,
) -> NullBuffer {
    match union.offsets() {
        Some(offsets) => {
            let mut active = vec![false; child_len];
            for (row, (&tid, &off)) in union.type_ids().iter().zip(offsets.iter()).enumerate() {
                if parent_nulls.is_some_and(|mask| mask.is_null(row)) {
                    continue;
                }
                if tid == type_id {
                    let idx = off as usize;
                    if idx < active.len() {
                        active[idx] = true;
                    }
                }
            }
            NullBuffer::from(active)
        }
        None => {
            let mut builder = BooleanBufferBuilder::new(child_len);
            for (row, &tid) in union.type_ids().iter().enumerate() {
                let active = tid == type_id && parent_nulls.is_none_or(|mask| mask.is_valid(row));
                builder.append(active);
            }
            NullBuffer::new(builder.finish())
        }
    }
}

fn validate_union_child_nullability(
    union: &UnionArray,
    type_id: i8,
    child_array: &ArrayRef,
    column_name: &str,
    child_field: &Field,
    parent_nulls: Option<&NullBuffer>,
) -> Result<()> {
    if !child_field.is_nullable()
        && let Some(nulls) = child_array.logical_nulls()
        && nulls.null_count() > 0
    {
        let has_active_null = match union.offsets() {
            Some(offsets) => union.type_ids().iter().zip(offsets.iter()).enumerate().any(
                |(row, (&tid, &off))| {
                    tid == type_id
                        && parent_nulls.is_none_or(|mask| mask.is_valid(row))
                        && nulls.is_null(off as usize)
                },
            ),
            None => union.type_ids().iter().enumerate().any(|(row, &tid)| {
                tid == type_id
                    && parent_nulls.is_none_or(|mask| mask.is_valid(row))
                    && nulls.is_null(row)
            }),
        };
        if has_active_null {
            return exec_err!(
                "Column '{}' union field '{}' is declared as non-nullable but contains null values",
                column_name,
                child_field.name()
            );
        }
    }
    Ok(())
}

fn cast_union_array_with_schema_evolution(
    source: &ArrayRef,
    target_field: &Field,
    target_fields: &UnionFields,
    target_mode: UnionMode,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    let (Some(source_union), DataType::Union(source_fields, source_mode)) = (
        source.as_any().downcast_ref::<UnionArray>(),
        source.data_type(),
    ) else {
        return exec_err!(
            "Cannot cast column of type {} to union type. Source must be a union to cast to union.",
            source.data_type()
        );
    };
    if *source_mode != target_mode {
        return exec_err!(
            "Cannot cast union column '{}' from mode {:?} to {:?}",
            target_field.name(),
            source_mode,
            target_mode
        );
    }
    let mut casted_children = Vec::with_capacity(target_fields.len());
    for (target_id, target_child) in target_fields.iter() {
        let Some((_, source_child_field)) = source_fields
            .iter()
            .find(|(source_id, _)| *source_id == target_id)
        else {
            return exec_err!(
                "Cannot cast union column '{}': target type ID {target_id} ('{}') is missing from source",
                target_field.name(),
                target_child.name()
            );
        };
        let source_child = source_union.child(target_id);
        let child_active_mask = field_has_non_nullable_constraint(target_child).then(|| {
            union_child_active_mask(source_union, target_id, source_child.len(), parent_nulls)
        });
        let casted_child = cast_array_with_schema_evolution_inner(
            source_child,
            Some(source_child_field.as_ref()),
            target_child.as_ref(),
            child_active_mask.as_ref(),
            cast_options,
            matching,
            cast_mode,
        )?;
        validate_union_child_nullability(
            source_union,
            target_id,
            &casted_child,
            target_field.name(),
            target_child.as_ref(),
            parent_nulls,
        )?;
        casted_children.push(casted_child);
    }
    Ok(Arc::new(UnionArray::try_new(
        target_fields.clone(),
        source_union.type_ids().clone(),
        source_union.offsets().cloned(),
        casted_children,
    )?))
}

fn cast_map_array_with_schema_evolution(
    source: &ArrayRef,
    column_name: &str,
    target_entries: &Arc<Field>,
    ordered: bool,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    let Some(source_map) = source.as_any().downcast_ref::<MapArray>() else {
        return exec_err!(
            "Cannot cast column of type {} to map type. Source must be a map to cast to map.",
            source.data_type()
        );
    };

    let DataType::Struct(target_kv_fields) = target_entries.data_type() else {
        return exec_err!(
            "Invalid map entries type {}, expected struct",
            target_entries.data_type()
        );
    };

    let effective_nulls = NullBuffer::union(parent_nulls, source_map.nulls());
    let entries_array: ArrayRef = Arc::new(source_map.entries().clone());
    let needs_null_cleanup = target_kv_fields
        .iter()
        .any(|f| field_has_non_nullable_constraint(f));
    let (prepared_entries_array, prepared_offsets) = prepare_list_values_and_offsets(
        source_map.offsets(),
        &entries_array,
        effective_nulls.as_ref(),
        needs_null_cleanup,
    )?;
    let prepared_entries = prepared_entries_array.as_struct();

    let num_entries = prepared_entries.len();
    let mut kv_arrays: Vec<ArrayRef> = Vec::with_capacity(target_kv_fields.len());
    let mut kv_fields: Vec<Arc<Field>> = Vec::with_capacity(target_kv_fields.len());

    for (index, target_child) in target_kv_fields.iter().enumerate() {
        kv_fields.push(Arc::clone(target_child));
        let kv_array =
            match map_entry_index(prepared_entries.fields(), index, target_child, cast_mode) {
                Some(i) => cast_array_with_schema_evolution_inner(
                    prepared_entries.column(i),
                    Some(&prepared_entries.fields()[i]),
                    target_child.as_ref(),
                    None,
                    cast_options,
                    matching,
                    cast_mode,
                )?,
                None => new_null_array_for_schema_evolution(
                    target_child.data_type(),
                    num_entries,
                    false,
                )?,
            };
        validate_child_field_logical_nullability(
            &kv_array,
            target_child.as_ref(),
            column_name,
            None,
        )?;
        kv_arrays.push(kv_array);
    }

    let new_entries = StructArray::try_new(kv_fields.into(), kv_arrays, None)?;
    Ok(Arc::new(MapArray::try_new(
        Arc::clone(target_entries),
        prepared_offsets,
        new_entries,
        effective_nulls,
        ordered,
    )?))
}

fn dictionary_active_mask<K: ArrowDictionaryKeyType>(
    dict: &DictionaryArray<K>,
    parent_nulls: Option<&NullBuffer>,
) -> NullBuffer {
    let mut used = vec![false; dict.values().len()];
    for (row, key) in dict.keys().iter().enumerate() {
        if parent_nulls.is_some_and(|mask| mask.is_null(row)) {
            continue;
        }
        if let Some(k) = key
            && let Some(idx) = k.to_usize()
            && idx < used.len()
        {
            used[idx] = true;
        }
    }
    NullBuffer::from(used)
}

fn dictionary_active_mask_dynamic(
    source: &dyn Array,
    parent_nulls: Option<&NullBuffer>,
) -> Result<NullBuffer> {
    downcast_dictionary_array! {
        source => Ok(dictionary_active_mask(source, parent_nulls)),
        other => exec_err!("Unsupported dictionary key type: {other}"),
    }
}

fn build_dictionary_array(keys: &dyn Array, values: ArrayRef) -> Result<ArrayRef> {
    downcast_integer_array! {
        keys => Ok(Arc::new(DictionaryArray::try_new(keys.clone(), values)?)),
        other => exec_err!("Unsupported dictionary key type: {other}"),
    }
}

fn fill_null_keys_with_zero<T: ArrowPrimitiveType>(keys: &PrimitiveArray<T>) -> ArrayRef {
    Arc::new(PrimitiveArray::<T>::from_iter_values(
        keys.iter().map(|v| v.unwrap_or_default()),
    ))
}

fn fill_null_dictionary_keys_with_zero(keys: &dyn Array) -> Result<ArrayRef> {
    downcast_integer_array! {
        keys => Ok(fill_null_keys_with_zero(keys)),
        other => exec_err!("Unsupported dictionary key type: {other}"),
    }
}

fn cast_from_dictionary_with_schema_evolution(
    source: &ArrayRef,
    source_field: Option<&Field>,
    source_val: &DataType,
    target_field: &Field,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    let dict = source.as_any_dictionary();
    // `active_mask` is only consumed by nested/container/dictionary/REE branches of
    // `cast_array_with_schema_evolution_inner`. Primitive target casts ignore `parent_nulls`
    // (top-level/parent nullability is validated after `take_for_schema_evolution`), so skip
    // building the mask for primitive targets.
    let target_uses_active_mask = target_field.data_type().is_nested()
        || matches!(
            target_field.data_type(),
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
        );
    let active_mask = (target_uses_active_mask
        && (field_has_non_nullable_constraint(target_field) || parent_nulls.is_some()))
    .then(|| dictionary_active_mask_dynamic(source.as_ref(), parent_nulls))
    .transpose()?;
    let source_val_field = match source_field {
        Some(field) => field
            .clone()
            .with_data_type(source_val.clone())
            .with_nullable(true),
        None => Field::new(target_field.name(), source_val.clone(), true),
    };
    let casted_values = cast_array_with_schema_evolution_inner(
        dict.values(),
        Some(&source_val_field),
        target_field,
        active_mask.as_ref(),
        cast_options,
        matching,
        cast_mode,
    )?;
    let keys = dict.keys();
    if !keys.is_empty() && keys.null_count() == keys.len() {
        let allow_non_nullable_leaf =
            parent_nulls.is_some_and(|mask| mask.null_count() == mask.len());
        return new_null_array_for_schema_evolution(
            target_field.data_type(),
            keys.len(),
            allow_non_nullable_leaf,
        );
    }
    if keys.null_count() > 0
        && matches!(
            target_field.data_type(),
            DataType::Union(_, _) | DataType::RunEndEncoded(_, _)
        )
        && type_rejects_null_take_indices(target_field.data_type())
        && let Some(mask) = parent_nulls
        && keys.nulls().is_some_and(|kn| mask.contains(kn))
    {
        let filled_keys = fill_null_dictionary_keys_with_zero(keys)?;
        return take_for_schema_evolution(&casted_values, filled_keys.as_ref());
    }
    take_for_schema_evolution(&casted_values, keys)
}

fn cast_dictionary_array_with_schema_evolution(
    source: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    let DataType::Dictionary(target_key, target_val) = target_field.data_type() else {
        return exec_err!(
            "Cannot cast column '{}' to non-dictionary type {}",
            target_field.name(),
            target_field.data_type()
        );
    };
    if let DataType::Dictionary(source_key, source_val) = source.data_type() {
        let dict = source.as_any_dictionary();
        let active_mask = type_has_non_nullable_constraint(target_val)
            .then(|| dictionary_active_mask_dynamic(source.as_ref(), parent_nulls))
            .transpose()?;
        let source_val_field = match source_field {
            Some(field) => field
                .clone()
                .with_data_type(source_val.as_ref().clone())
                .with_nullable(true),
            None => Field::new("value", source_val.as_ref().clone(), true),
        };
        let target_val_field = Field::new("value", target_val.as_ref().clone(), true);
        let casted_values = cast_array_with_schema_evolution_inner(
            dict.values(),
            Some(&source_val_field),
            &target_val_field,
            active_mask.as_ref(),
            cast_options,
            matching,
            cast_mode,
        )?;
        let casted_keys;
        let keys_ref: &dyn Array = if source_key.as_ref() == target_key.as_ref() {
            dict.keys()
        } else {
            casted_keys = cast_with_options(dict.keys(), target_key, cast_options)?;
            if casted_keys.null_count() > dict.keys().null_count() {
                return exec_err!(
                    "Could not convert {} dictionary indexes from {} to {}",
                    casted_keys.null_count() - dict.keys().null_count(),
                    source_key,
                    target_key
                );
            }
            casted_keys.as_ref()
        };
        return build_dictionary_array(keys_ref, casted_values);
    }

    if cast_mode == SchemaEvolutionCastMode::Strict
        && !target_val.is_nested()
        && !matches!(target_val.as_ref(), DataType::RunEndEncoded(_, _))
        && can_cast_types(source.data_type(), target_field.data_type())
    {
        return Ok(cast_with_options(
            source,
            target_field.data_type(),
            cast_options,
        )?);
    }
    let value_target = Field::new(
        target_field.name(),
        target_val.as_ref().clone(),
        target_field.is_nullable(),
    );
    let casted_val = cast_array_with_schema_evolution_inner(
        source,
        source_field,
        &value_target,
        parent_nulls,
        cast_options,
        matching,
        cast_mode,
    )?;
    Ok(cast_with_options(
        &casted_val,
        target_field.data_type(),
        cast_options,
    )?)
}

fn slice_run_end_values_and_active_mask<K: RunEndIndexType>(
    source: &ArrayRef,
    parent_nulls: Option<&NullBuffer>,
) -> (ArrayRef, Option<NullBuffer>) {
    let run_array = source.as_run::<K>();
    let run_ends = run_array.run_ends();
    let values_slice = run_array.values_slice();
    let active_runs = parent_nulls.map(|mask| {
        let mut prev_end = 0usize;
        let mut builder = BooleanBufferBuilder::new(values_slice.len());
        for end in run_ends.sliced_values() {
            let end = end.as_usize();
            let active = (prev_end..end).any(|row| mask.is_valid(row));
            builder.append(active);
            prev_end = end;
        }
        NullBuffer::new(builder.finish())
    });
    (values_slice, active_runs)
}

fn slice_run_end_encoded<K: RunEndIndexType>(
    source: &ArrayRef,
    parent_nulls: Option<&NullBuffer>,
) -> (ArrayRef, ArrayRef, Option<NullBuffer>) {
    let run_array = source.as_run::<K>();
    let run_ends = run_array.run_ends();
    let run_ends_array: ArrayRef =
        if run_ends.offset() == 0 && run_ends.len() == run_ends.max_value() {
            Arc::new(PrimitiveArray::<K>::new(run_ends.inner().clone(), None))
        } else {
            Arc::new(PrimitiveArray::<K>::from_iter_values(
                run_ends.sliced_values(),
            ))
        };
    let (values_slice, active_runs) =
        slice_run_end_values_and_active_mask::<K>(source, parent_nulls);
    (values_slice, run_ends_array, active_runs)
}

fn expand_run_end_indices<K: RunEndIndexType>(
    source: &ArrayRef,
) -> Result<datafusion::arrow::array::UInt32Array> {
    let run_array = source.as_run::<K>();
    let mut indices = Vec::with_capacity(run_array.len());
    let mut prev_end = 0usize;
    for (phys_idx, end) in run_array.run_ends().sliced_values().enumerate() {
        let phys_idx = u32::try_from(phys_idx).map_err(|_| {
            exec_datafusion_err!("RunEndEncoded run count {phys_idx} exceeds u32::MAX")
        })?;
        let end = end.as_usize();
        indices.resize(indices.len() + (end - prev_end), phys_idx);
        prev_end = end;
    }
    Ok(datafusion::arrow::array::UInt32Array::from(indices))
}

fn cast_from_run_end_encoded_typed<K: RunEndIndexType>(
    source: &ArrayRef,
    source_values: &Field,
    target_field: &Field,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    let (values_slice, active_runs) =
        slice_run_end_values_and_active_mask::<K>(source, parent_nulls);
    let casted_values = cast_array_with_schema_evolution_inner(
        &values_slice,
        Some(source_values),
        target_field,
        active_runs.as_ref(),
        cast_options,
        matching,
        cast_mode,
    )?;
    if source.is_empty() {
        return Ok(casted_values);
    }
    let indices = expand_run_end_indices::<K>(source)?;
    take_for_schema_evolution(&casted_values, &indices)
}

fn cast_from_run_end_encoded_with_schema_evolution(
    source: &ArrayRef,
    source_run_ends: &Field,
    source_values: &Field,
    target_field: &Field,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    match source_run_ends.data_type() {
        DataType::Int16 => cast_from_run_end_encoded_typed::<Int16Type>(
            source,
            source_values,
            target_field,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        DataType::Int32 => cast_from_run_end_encoded_typed::<Int32Type>(
            source,
            source_values,
            target_field,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        DataType::Int64 => cast_from_run_end_encoded_typed::<Int64Type>(
            source,
            source_values,
            target_field,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        ),
        other => exec_err!(
            "Cannot cast RunEndEncoded column '{}' with run-end type {}",
            target_field.name(),
            other
        ),
    }
}

#[expect(clippy::too_many_arguments)]
fn cast_run_end_encoded_array_with_schema_evolution(
    source: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    target_run_ends: &Field,
    target_values: &Field,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    check_run_end_capacity(source.len(), target_run_ends.data_type())?;
    let DataType::RunEndEncoded(source_run_ends, source_values) = source.data_type() else {
        let casted_values = cast_array_with_schema_evolution_inner(
            source,
            source_field,
            target_values,
            parent_nulls,
            cast_options,
            matching,
            cast_mode,
        )?;
        validate_run_end_values_nullability(
            &casted_values,
            target_field.name(),
            target_values,
            parent_nulls,
        )?;
        let encoded = cast_with_options(&casted_values, target_field.data_type(), cast_options)?;
        let encoded_data = encoded.to_data();
        let data = ArrayData::builder(target_field.data_type().clone())
            .len(encoded_data.len())
            .child_data(encoded_data.child_data().to_vec())
            .build()?;
        return Ok(make_array(data));
    };
    let (values_slice, run_ends_array, active_runs) = match source_run_ends.data_type() {
        DataType::Int16 => slice_run_end_encoded::<Int16Type>(source, parent_nulls),
        DataType::Int32 => slice_run_end_encoded::<Int32Type>(source, parent_nulls),
        DataType::Int64 => slice_run_end_encoded::<Int64Type>(source, parent_nulls),
        other => {
            return exec_err!(
                "Cannot cast RunEndEncoded column '{}' with run-end type {}",
                target_field.name(),
                other
            );
        }
    };
    let casted_values = cast_array_with_schema_evolution_inner(
        &values_slice,
        Some(source_values.as_ref()),
        target_values,
        active_runs.as_ref(),
        cast_options,
        matching,
        cast_mode,
    )?;
    validate_run_end_values_nullability(
        &casted_values,
        target_field.name(),
        target_values,
        active_runs.as_ref(),
    )?;
    let casted_run_ends = if run_ends_array.data_type() == target_run_ends.data_type() {
        run_ends_array
    } else {
        cast_with_options(&run_ends_array, target_run_ends.data_type(), cast_options)?
    };
    let data = ArrayData::builder(target_field.data_type().clone())
        .len(source.len())
        .child_data(vec![casted_run_ends.to_data(), casted_values.to_data()])
        .build()?;
    Ok(make_array(data))
}

fn validate_same_type_unchecked_nullability(
    array: &ArrayRef,
    data_type: &DataType,
    column_name: &str,
    parent_nulls: Option<&NullBuffer>,
) -> Result<()> {
    match data_type {
        DataType::Union(fields, _) => {
            if let Some(union) = array.as_any().downcast_ref::<UnionArray>() {
                for (tid, child_field) in fields.iter() {
                    let child = union.child(tid);
                    validate_union_child_nullability(
                        union,
                        tid,
                        child,
                        column_name,
                        child_field.as_ref(),
                        parent_nulls,
                    )?;
                    if type_needs_same_type_nullability_check(child_field.data_type()) {
                        let mask = union_child_active_mask(union, tid, child.len(), parent_nulls);
                        validate_same_type_unchecked_nullability(
                            child,
                            child_field.data_type(),
                            column_name,
                            Some(&mask),
                        )?;
                    }
                }
            }
        }
        DataType::RunEndEncoded(run_ends, values) => {
            let (values_slice, active_runs) = match run_ends.data_type() {
                DataType::Int16 => {
                    slice_run_end_values_and_active_mask::<Int16Type>(array, parent_nulls)
                }
                DataType::Int32 => {
                    slice_run_end_values_and_active_mask::<Int32Type>(array, parent_nulls)
                }
                DataType::Int64 => {
                    slice_run_end_values_and_active_mask::<Int64Type>(array, parent_nulls)
                }
                _ => return Ok(()),
            };
            validate_run_end_values_nullability(
                &values_slice,
                column_name,
                values,
                active_runs.as_ref(),
            )?;
            if type_needs_same_type_nullability_check(values.data_type()) {
                validate_same_type_unchecked_nullability(
                    &values_slice,
                    values.data_type(),
                    column_name,
                    active_runs.as_ref(),
                )?;
            }
        }
        DataType::Struct(fields) => {
            if let Some(s) = array.as_any().downcast_ref::<StructArray>() {
                let effective = NullBuffer::union(parent_nulls, s.nulls());
                for (col, field) in s.columns().iter().zip(fields.iter()) {
                    validate_child_field_logical_nullability(
                        col,
                        field.as_ref(),
                        column_name,
                        effective.as_ref(),
                    )?;
                    if type_needs_same_type_nullability_check(field.data_type()) {
                        validate_same_type_unchecked_nullability(
                            col,
                            field.data_type(),
                            column_name,
                            effective.as_ref(),
                        )?;
                    }
                }
            }
        }
        DataType::List(elem) => {
            validate_same_type_list_nullability::<i32>(array, elem, column_name, parent_nulls)?
        }
        DataType::LargeList(elem) => {
            validate_same_type_list_nullability::<i64>(array, elem, column_name, parent_nulls)?
        }
        DataType::FixedSizeList(elem, size) => {
            if let Some(list) = array.as_any().downcast_ref::<FixedSizeListArray>() {
                let effective = NullBuffer::union(parent_nulls, list.nulls());
                let expanded = effective.as_ref().map(|n| n.expand(*size as usize));
                validate_child_field_logical_nullability(
                    list.values(),
                    elem.as_ref(),
                    column_name,
                    expanded.as_ref(),
                )?;
                if type_needs_same_type_nullability_check(elem.data_type()) {
                    validate_same_type_unchecked_nullability(
                        list.values(),
                        elem.data_type(),
                        column_name,
                        expanded.as_ref(),
                    )?;
                }
            }
        }
        DataType::ListView(elem) => {
            validate_same_type_list_view_nullability::<i32>(array, elem, column_name, parent_nulls)?
        }
        DataType::LargeListView(elem) => {
            validate_same_type_list_view_nullability::<i64>(array, elem, column_name, parent_nulls)?
        }
        DataType::Map(entries, _) => {
            if let Some(map) = array.as_any().downcast_ref::<MapArray>() {
                let effective = NullBuffer::union(parent_nulls, map.nulls());
                let entries_array: ArrayRef = Arc::new(map.entries().clone());
                let (prepared, _) = prepare_list_values_and_offsets(
                    map.offsets(),
                    &entries_array,
                    effective.as_ref(),
                    true,
                )?;
                validate_same_type_unchecked_nullability(
                    &prepared,
                    entries.data_type(),
                    column_name,
                    None,
                )?;
            }
        }
        DataType::Dictionary(_, val_type) => {
            let active_mask = dictionary_active_mask_dynamic(array.as_ref(), parent_nulls)?;
            validate_same_type_unchecked_nullability(
                array.as_any_dictionary().values(),
                val_type,
                column_name,
                Some(&active_mask),
            )?;
        }
        _ => {}
    }
    Ok(())
}

fn validate_same_type_list_nullability<O: OffsetSizeTrait>(
    array: &ArrayRef,
    elem: &Field,
    column_name: &str,
    parent_nulls: Option<&NullBuffer>,
) -> Result<()> {
    if let Some(list) = array.as_any().downcast_ref::<GenericListArray<O>>() {
        let effective = NullBuffer::union(parent_nulls, list.nulls());
        let (values, _) = prepare_list_values_and_offsets(
            list.offsets(),
            list.values(),
            effective.as_ref(),
            true,
        )?;
        validate_child_field_logical_nullability(&values, elem, column_name, None)?;
        if type_needs_same_type_nullability_check(elem.data_type()) {
            validate_same_type_unchecked_nullability(&values, elem.data_type(), column_name, None)?;
        }
    }
    Ok(())
}

fn validate_same_type_list_view_nullability<O: OffsetSizeTrait>(
    array: &ArrayRef,
    elem: &Field,
    column_name: &str,
    parent_nulls: Option<&NullBuffer>,
) -> Result<()> {
    let Some(list) = array.as_any().downcast_ref::<GenericListViewArray<O>>() else {
        return Ok(());
    };
    let needs_elem_null_check = !elem.is_nullable();
    let needs_deep_check = type_needs_same_type_nullability_check(elem.data_type());
    if !needs_elem_null_check && !needs_deep_check {
        return Ok(());
    }
    let values = list.values();
    if !needs_deep_check && values.logical_null_count() == 0 {
        return Ok(());
    }
    let effective = NullBuffer::union(parent_nulls, list.nulls());
    let (coverage, _) = compute_list_view_coverage(
        list.offsets(),
        list.sizes(),
        values.len(),
        effective.as_ref(),
    )?;
    let (values_slice, active_mask) = match coverage {
        ActiveListViewCoverage::Empty => return Ok(()),
        ActiveListViewCoverage::Contiguous { start, end } => {
            let slice = if start == 0 && end == values.len() {
                Arc::clone(values)
            } else {
                values.slice(start, end - start)
            };
            (slice, None)
        }
        ActiveListViewCoverage::Gapped {
            min_start,
            max_end,
            intervals,
        } => {
            let slice = values.slice(min_start, max_end - min_start);
            let mask = build_active_mask_from_intervals(min_start, max_end, &intervals);
            (slice, Some(mask))
        }
    };
    if needs_elem_null_check && has_unmasked_nulls(&values_slice, active_mask.as_ref()) {
        return exec_err!(
            "Column '{}' list element field '{}' is declared as non-nullable but contains null values",
            column_name,
            elem.name()
        );
    }
    if needs_deep_check {
        validate_same_type_unchecked_nullability(
            &values_slice,
            elem.data_type(),
            column_name,
            active_mask.as_ref(),
        )?;
    }
    Ok(())
}

fn cast_variant_array_with_schema_evolution(
    source: &ArrayRef,
    target_field: &Field,
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
) -> Result<ArrayRef> {
    let DataType::Struct(target_fields) = target_field.data_type() else {
        return exec_err!(
            "Cannot cast variant column to non-struct type {}",
            target_field.data_type()
        );
    };
    let variant = VariantArray::try_new(source.as_ref())?;
    let unshredded = unshred_variant(&variant)?;
    let unshredded = Arc::new(unshredded.into_inner()) as ArrayRef;
    cast_struct_array_to_fields(
        &unshredded,
        target_field.name(),
        target_fields,
        parent_nulls,
        cast_options,
        StructFieldMatching::Name,
        SchemaEvolutionCastMode::Strict,
    )
}

fn cast_struct_array_with_schema_evolution(
    source: &ArrayRef,
    column_name: &str,
    target_fields: &[Arc<Field>],
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    if !source.is_empty() && source.null_count() == source.len() {
        return new_null_array_for_schema_evolution(
            &DataType::Struct(target_fields.to_vec().into()),
            source.len(),
            true,
        );
    }

    let Some(source_struct) = source.as_any().downcast_ref::<StructArray>() else {
        return exec_err!(
            "Cannot cast column of type {} to struct type. Source must be a struct to cast to struct.",
            source.data_type()
        );
    };
    validate_struct_compatibility_with_variant(
        source_struct.fields(),
        target_fields,
        matching,
        cast_mode,
    )?;
    cast_struct_array_to_fields(
        source,
        column_name,
        target_fields,
        parent_nulls,
        cast_options,
        matching,
        cast_mode,
    )
}

fn cast_struct_array_to_fields(
    source: &ArrayRef,
    column_name: &str,
    target_fields: &[Arc<Field>],
    parent_nulls: Option<&NullBuffer>,
    cast_options: &CastOptions,
    matching: StructFieldMatching,
    cast_mode: SchemaEvolutionCastMode,
) -> Result<ArrayRef> {
    let Some(source_struct) = source.as_any().downcast_ref::<StructArray>() else {
        return exec_err!(
            "Cannot cast column of type {} to struct type. Source must be a struct to cast to struct.",
            source.data_type()
        );
    };
    let num_rows = source.len();
    let effective_nulls = NullBuffer::union(parent_nulls, source_struct.nulls());
    let mut fields: Vec<Arc<Field>> = Vec::with_capacity(target_fields.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(target_fields.len());
    let positional = has_exact_positional_names(source_struct.fields(), target_fields, matching);

    for (target_index, target_child) in target_fields.iter().enumerate() {
        fields.push(Arc::clone(target_child));
        let matched = if positional {
            source_struct
                .fields()
                .get(target_index)
                .map(|source_child| (target_index, source_child))
        } else {
            find_matching_struct_field(source_struct.fields(), target_child, matching)?
        };
        let child_array = match matched {
            Some((source_index, source_child)) => cast_array_with_schema_evolution_inner(
                source_struct.column(source_index),
                Some(source_child),
                target_child.as_ref(),
                effective_nulls.as_ref(),
                cast_options,
                matching,
                cast_mode,
            )?,
            None => match field_default_array(target_child, num_rows)? {
                Some(value) => value,
                None => new_null_array_for_schema_evolution(
                    target_child.data_type(),
                    num_rows,
                    effective_nulls
                        .as_ref()
                        .is_some_and(|nulls| nulls.null_count() == num_rows),
                )?,
            },
        };
        validate_child_field_logical_nullability(
            &child_array,
            target_child.as_ref(),
            column_name,
            effective_nulls.as_ref(),
        )?;
        arrays.push(child_array);
    }

    Ok(Arc::new(StructArray::try_new_with_length(
        fields.into(),
        arrays,
        effective_nulls,
        num_rows,
    )?))
}

#[cfg(test)]
#[expect(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{
        BinaryViewArray, Decimal128Array, Int16Array, Int32Array, Int64Array, LargeListViewArray,
        ListViewArray, NullArray, RunArray, StringArray, TimestampMicrosecondArray,
        TimestampMillisecondArray,
    };
    use datafusion::arrow::datatypes::TimeUnit;
    use parquet_variant_compute::{VariantType, json_to_variant, shred_variant, variant_to_json};

    use super::*;

    fn cast_by_name(array: &ArrayRef, target: &Field) -> Result<ArrayRef> {
        cast_array_with_schema_evolution(
            array,
            target,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )
    }

    #[test]
    fn explicit_aliases_match_unidentified_fields_only() -> Result<()> {
        let field = Field::new("reserved", DataType::Utf8, true).with_metadata(
            std::collections::HashMap::from([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                "[\"reserved\"]".to_string(),
            )]),
        );
        let plain = vec![Arc::new(Field::new("reserved", DataType::Utf8, true))];
        assert!(
            find_matching_struct_field(&plain, &field, StructFieldMatching::FieldId)?.is_some()
        );
        let reused = vec![field_with_id("reserved", PARQUET_FIELD_ID_META_KEY, 1)];
        assert!(
            find_matching_struct_field(&reused, &field, StructFieldMatching::FieldId)?.is_none()
        );
        let unaliased = Field::new("reserved", DataType::Utf8, true);
        assert!(
            find_matching_struct_field(&plain, &unaliased, StructFieldMatching::FieldId)?.is_none()
        );
        assert!(
            find_matching_struct_field(
                &[plain[0].clone(), plain[0].clone()],
                &field,
                StructFieldMatching::FieldId
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn exact_physical_name_matches_identified_and_unidentified_fields() -> Result<()> {
        let target =
            Field::new("_row-id-col-1", DataType::Int64, true).with_metadata(HashMap::from([(
                FIELD_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "_row-id-col-1".to_string(),
            )]));
        let identified_ic3 = vec![
            field_with_id("col-1", PARQUET_FIELD_ID_META_KEY, 1),
            field_with_id("_row-id-col-1", PARQUET_FIELD_ID_META_KEY, 2_147_483_540),
        ];
        assert_eq!(
            find_matching_struct_field(&identified_ic3, &target, StructFieldMatching::FieldId)?
                .map(|(idx, field)| (idx, field.name().as_str())),
            Some((1, "_row-id-col-1"))
        );
        let index = StructFieldIndex::new(&identified_ic3, StructFieldMatching::FieldId);
        assert_eq!(
            index.find_matching_field(&target)?,
            find_matching_struct_field(&identified_ic3, &target, StructFieldMatching::FieldId)?
        );

        // Arbitrary Parquet field IDs match by physical name too.
        let identified_arbitrary = vec![field_with_id(
            "_row-id-col-1",
            PARQUET_FIELD_ID_META_KEY,
            999,
        )];
        assert_eq!(
            find_matching_struct_field(
                &identified_arbitrary,
                &target,
                StructFieldMatching::FieldId
            )?
            .map(|(idx, field)| (idx, field.name().as_str())),
            Some((0, "_row-id-col-1"))
        );

        // Unidentified physical columns match as well.
        let unidentified = vec![Arc::new(Field::new("_row-id-col-1", DataType::Int64, true))];
        assert_eq!(
            find_matching_struct_field(&unidentified, &target, StructFieldMatching::FieldId)?
                .map(|(idx, field)| (idx, field.name().as_str())),
            Some((0, "_row-id-col-1"))
        );

        // A different physical name carrying the reserved Iceberg field ID does not falsely match.
        let wrong_name = vec![field_with_id(
            "other_col",
            PARQUET_FIELD_ID_META_KEY,
            2_147_483_540,
        )];
        assert!(
            find_matching_struct_field(&wrong_name, &target, StructFieldMatching::FieldId)?
                .is_none()
        );

        // An explicit field ID on the target still takes precedence and never falls back to
        // matching an identified source field with a different field ID by physical name.
        let target_with_id =
            Field::new("_row-id-col-1", DataType::Int64, true).with_metadata(HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), "42".to_string()),
                (
                    FIELD_PHYSICAL_NAME_METADATA_KEY.to_string(),
                    "_row-id-col-1".to_string(),
                ),
            ]));
        assert!(
            find_matching_struct_field(
                &identified_ic3,
                &target_with_id,
                StructFieldMatching::FieldId
            )?
            .is_none()
        );
        assert!(index.find_matching_field(&target_with_id)?.is_none());

        // Duplicate physical names (identified + identified, or identified + unidentified) error
        // identically across linear lookup and StructFieldIndex.
        for duplicate_source in [
            vec![
                field_with_id("_row-id-col-1", PARQUET_FIELD_ID_META_KEY, 999),
                field_with_id("_row-id-col-1", PARQUET_FIELD_ID_META_KEY, 1000),
            ],
            vec![
                field_with_id("_row-id-col-1", PARQUET_FIELD_ID_META_KEY, 999),
                Arc::new(Field::new("_row-id-col-1", DataType::Int64, true)),
            ],
        ] {
            let linear_err = find_matching_struct_field(
                &duplicate_source,
                &target,
                StructFieldMatching::FieldId,
            )
            .expect_err("expected duplicate physical name error")
            .to_string();
            let indexed_err =
                StructFieldIndex::new(&duplicate_source, StructFieldMatching::FieldId)
                    .find_matching_field(&target)
                    .expect_err("expected duplicate physical name error")
                    .to_string();
            assert_eq!(indexed_err, linear_err);
        }

        // Physical expression adapter rewrites references to the matched identified physical column.
        let logical = Arc::new(Schema::new(vec![
            Field::new("col-1", DataType::Int64, true).with_metadata(HashMap::from([(
                "delta.columnMapping.id".to_string(),
                "1".to_string(),
            )])),
            target,
        ]));
        let physical = Arc::new(Schema::new(vec![
            field_with_id("_row-id-col-1", PARQUET_FIELD_ID_META_KEY, 2_147_483_540),
            field_with_id("col-1", PARQUET_FIELD_ID_META_KEY, 1),
        ]));
        let adapter = create_schema_evolution_adapter(
            logical,
            physical,
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::RelaxedTimezone,
        )?;
        let rewritten = adapter.rewrite(Arc::new(Column::new("_row-id-col-1", 1)))?;
        let col = rewritten
            .downcast_ref::<Column>()
            .expect("expected physical column reference");
        assert_eq!(col.name(), "_row-id-col-1");
        assert_eq!(col.index(), 0);
        Ok(())
    }

    #[test]
    fn missing_defaults_and_aliases_preserve_field_identity() -> Result<()> {
        let mut metadata = std::collections::HashMap::from([
            (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
            (
                FIELD_ALIASES_METADATA_KEY.to_string(),
                "[\"legacy\"]".to_string(),
            ),
            (
                FIELD_DEFAULT_METADATA_KEY.to_string(),
                encode_field_default(&ScalarValue::Int64(Some(42)))?,
            ),
        ]);
        let logical = Arc::new(Schema::new(vec![
            Field::new("current", DataType::Int64, false).with_metadata(metadata.clone()),
        ]));
        let legacy = Arc::new(Schema::new(vec![Field::new(
            "legacy",
            DataType::Int64,
            true,
        )]));
        let adapter = create_schema_evolution_adapter(
            logical.clone(),
            legacy,
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::Strict,
        )?;
        assert!(
            adapter
                .rewrite(Arc::new(Column::new("current", 0)))?
                .downcast_ref::<Column>()
                .is_some()
        );
        let identified = Arc::new(Schema::new(vec![
            Arc::new(Field::new("legacy", DataType::Int64, true)),
            field_with_id("renamed", PARQUET_FIELD_ID_META_KEY, 1),
        ]));
        let adapter = create_schema_evolution_adapter(
            logical.clone(),
            identified,
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::Strict,
        )?;
        assert_eq!(
            adapter
                .rewrite(Arc::new(Column::new("current", 0)))?
                .downcast_ref::<Column>()
                .unwrap()
                .index(),
            1
        );
        let reused = Arc::new(Schema::new(vec![field_with_id(
            "legacy",
            PARQUET_FIELD_ID_META_KEY,
            2,
        )]));
        let adapter = create_schema_evolution_adapter(
            logical,
            reused,
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::Strict,
        )?;
        assert_eq!(
            adapter
                .rewrite(Arc::new(Column::new("current", 0)))?
                .downcast_ref::<Literal>()
                .unwrap()
                .value(),
            &ScalarValue::Int64(Some(42))
        );
        metadata.remove(FIELD_DEFAULT_METADATA_KEY);
        let required = Arc::new(Schema::new(vec![
            Field::new("current", DataType::Int64, false).with_metadata(metadata),
        ]));
        let adapter = create_schema_evolution_adapter(
            required,
            Arc::new(Schema::empty()),
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::Strict,
        )?;
        assert!(
            adapter
                .rewrite(Arc::new(Column::new("current", 0)))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn list_default_projection_preserves_element_metadata() -> Result<()> {
        let element = field_with_id("item", PARQUET_FIELD_ID_META_KEY, 2);
        let values = Arc::new(Int64Array::from(vec![7, 9])) as ArrayRef;
        let array = Arc::new(ListArray::new(
            element.clone(),
            OffsetBuffer::new(vec![0i32, 2].into()),
            values,
            None,
        ));
        let default = ScalarValue::List(array);
        let target = Field::new("values", DataType::List(element), true).with_metadata(
            std::collections::HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
                (
                    FIELD_DEFAULT_METADATA_KEY.to_string(),
                    encode_field_default(&default)?,
                ),
            ]),
        );
        let logical = Arc::new(Schema::new(vec![target.clone()]));
        let physical = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let adapter = create_schema_evolution_adapter(
            logical,
            physical.clone(),
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::Strict,
        )?;
        let batch = RecordBatch::try_new(physical, vec![Arc::new(Int64Array::from(vec![1, 2]))])?;
        let expression = adapter.rewrite(Arc::new(Column::new("values", 0)))?;
        let expression = datafusion::physical_expr::simplifier::PhysicalExprSimplifier::new(
            batch.schema().as_ref(),
        )
        .simplify(expression)?;
        let values = expression.evaluate(&batch)?.into_array(2)?;
        assert_eq!(values.data_type(), target.data_type());
        assert_eq!(
            values
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap()
                .value(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[7, 9]
        );
        Ok(())
    }

    #[test]
    fn virtual_row_numbers_survive_column_mapping() -> Result<()> {
        let row_number =
            Arc::new(Field::new("position", DataType::Int64, false).with_extension_type(RowNumber));
        let logical = Arc::new(Schema::new(vec![Arc::clone(&row_number)]));
        let physical = Arc::new(Schema::new(vec![
            Arc::new(Field::new("data", DataType::Int64, true)),
            row_number,
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&physical),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![10, 100])),
            ],
        )?;
        for matching in [
            StructFieldMatching::PhysicalName,
            StructFieldMatching::FieldId,
        ] {
            let adapter = create_schema_evolution_adapter(
                Arc::clone(&logical),
                Arc::clone(&physical),
                matching,
                SchemaEvolutionCastMode::Strict,
            )?;
            let expr = adapter.rewrite(Arc::new(Column::new("position", 0)))?;
            assert!(
                expr.downcast_ref::<Column>()
                    .is_some_and(|column| column.index() == 1)
            );
            assert_eq!(
                expr.evaluate(&batch)?.into_array(2)?.as_ref(),
                batch.column(1).as_ref()
            );
        }
        Ok(())
    }

    fn variant_field(name: &str) -> Field {
        Field::new(
            name,
            DataType::Struct(
                vec![
                    Field::new("metadata", DataType::Binary, false),
                    Field::new("value", DataType::Binary, false),
                ]
                .into(),
            ),
            true,
        )
        .with_extension_type(VariantType)
    }

    fn field_with_id(name: &str, metadata_key: &str, id: i64) -> Arc<Field> {
        Arc::new(
            Field::new(name, DataType::Int64, true)
                .with_metadata(HashMap::from([(metadata_key.to_string(), id.to_string())])),
        )
    }

    #[test]
    fn projected_list_uses_physical_field_identity() -> Result<()> {
        let list = |fields: Vec<Arc<Field>>| {
            let item = Field::new("element", DataType::Struct(fields.into()), true);
            Arc::new(Field::new("a", DataType::List(Arc::new(item)), true))
        };
        let field = |name, id| field_with_id(name, PARQUET_FIELD_ID_META_KEY, id);
        let source = list(vec![field("x", 7), field("old_x", 5)]);
        let project = |target| {
            physical_projection(&source, &list(vec![target]), StructFieldMatching::FieldId)
        };
        assert_eq!(project(field("x", 5))?, Some(list(vec![field("old_x", 5)])));
        assert_eq!(project(field("x", 9))?, None);
        let mapped = Field::new("x", DataType::Int64, true).with_metadata(HashMap::from([(
            DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY.to_owned(),
            "old_x".to_owned(),
        )]));
        assert_eq!(
            physical_projection(
                &source,
                &list(vec![Arc::new(mapped)]),
                StructFieldMatching::PhysicalName
            )?,
            Some(list(vec![field("old_x", 5)]))
        );
        Ok(())
    }

    #[test]
    fn maps_top_level_columns_by_field_id() -> Result<()> {
        let logical_schema = Arc::new(Schema::new(vec![
            field_with_id("renamed_b", PARQUET_FIELD_ID_META_KEY, 2),
            field_with_id("renamed_a", PARQUET_FIELD_ID_META_KEY, 1),
        ]));
        let physical_schema = Arc::new(Schema::new(vec![
            field_with_id("old_a", PARQUET_FIELD_ID_META_KEY, 1),
            field_with_id("old_b", PARQUET_FIELD_ID_META_KEY, 2),
        ]));
        let adapter = create_schema_evolution_adapter(
            logical_schema,
            Arc::clone(&physical_schema),
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::Strict,
        )?;

        let rewritten = adapter.rewrite(Arc::new(Column::new("renamed_b", 0)))?;
        let column = rewritten
            .downcast_ref::<Column>()
            .expect("rewritten column");
        assert_eq!(column.name(), "old_b");
        assert_eq!(column.index(), 1);

        let renamed_in_place = Arc::new(Schema::new(vec![
            field_with_id("renamed_a", PARQUET_FIELD_ID_META_KEY, 1),
            field_with_id("renamed_b", PARQUET_FIELD_ID_META_KEY, 2),
        ]));
        let adapter = create_schema_evolution_adapter(
            renamed_in_place,
            physical_schema,
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::Strict,
        )?;
        let rewritten = adapter.rewrite(Arc::new(Column::new("renamed_a", 0)))?;
        let column = rewritten
            .downcast_ref::<Column>()
            .expect("rewritten column");
        assert_eq!(column.name(), "old_a");
        assert_eq!(column.index(), 0);
        Ok(())
    }

    #[test]
    fn cast_struct_fields_by_column_id() -> Result<()> {
        let source_fields = vec![
            field_with_id("col-a", PARQUET_FIELD_ID_META_KEY, 1),
            field_with_id("col-b", PARQUET_FIELD_ID_META_KEY, 2),
        ];
        let source = Arc::new(StructArray::new(
            source_fields.into(),
            vec![
                Arc::new(Int64Array::from(vec![Some(10)])),
                Arc::new(Int64Array::from(vec![Some(20)])),
            ],
            None,
        )) as ArrayRef;
        let target_fields = vec![
            field_with_id("logical_b", "delta.columnMapping.id", 2),
            field_with_id("logical_a", "delta.columnMapping.id", 1),
        ];
        let target_field = Field::new("root", DataType::Struct(target_fields.clone().into()), true);

        assert!(can_cast_field_with_schema_evolution(
            &Field::new("root", source.data_type().clone(), true),
            &target_field,
            StructFieldMatching::FieldId,
            SchemaEvolutionCastMode::Strict,
        )?);
        let casted = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::FieldId,
        )?;
        let casted = casted
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct array");

        assert!(casted.fields().iter().eq(target_fields.iter()));
        assert_eq!(
            casted
                .column_by_name("logical_b")
                .expect("logical_b")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .value(0),
            20,
        );
        assert_eq!(
            casted
                .column_by_name("logical_a")
                .expect("logical_a")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .value(0),
            10,
        );
        Ok(())
    }

    #[test]
    fn list_offset_width_cast_preserves_field_ids_and_slices() -> Result<()> {
        let source_fields = vec![
            field_with_id("old_a", PARQUET_FIELD_ID_META_KEY, 1),
            field_with_id("old_b", PARQUET_FIELD_ID_META_KEY, 2),
        ];
        let values: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![0, 10, 20, 30])),
            Arc::new(Int64Array::from(vec![0, 100, 200, 300])),
        ];
        let source_values = Arc::new(StructArray::new(
            source_fields.clone().into(),
            values.clone(),
            None,
        ));
        let source_element = Arc::new(Field::new(
            "element",
            DataType::Struct(source_fields.into()),
            true,
        ));
        let target_fields = vec![
            field_with_id("renamed_b", PARQUET_FIELD_ID_META_KEY, 2),
            field_with_id("renamed_a", PARQUET_FIELD_ID_META_KEY, 1),
        ];
        let target_values = Arc::new(StructArray::new(
            target_fields.clone().into(),
            vec![values[1].clone(), values[0].clone()],
            None,
        ));
        let target_element = Arc::new(Field::new(
            "element",
            DataType::Struct(target_fields.into()),
            true,
        ));
        let offsets = OffsetBuffer::new(vec![0_i32, 1, 3, 3, 3, 4].into());
        let nulls = Some(NullBuffer::from(vec![true, true, true, false, true]));
        let source: ArrayRef = Arc::new(
            ListArray::new(
                source_element.clone(),
                offsets.clone(),
                source_values,
                nulls.clone(),
            )
            .slice(1, 4),
        );
        let expected: ArrayRef = Arc::new(
            ListArray::new(target_element.clone(), offsets, target_values, nulls).slice(1, 4),
        );

        for target_is_large in [false, true] {
            let (source, expected) = if target_is_large {
                (
                    source.clone(),
                    cast_with_options(
                        &expected,
                        &DataType::LargeList(target_element.clone()),
                        &DEFAULT_CAST_OPTIONS,
                    )?,
                )
            } else {
                (
                    cast_with_options(
                        &source,
                        &DataType::LargeList(source_element.clone()),
                        &DEFAULT_CAST_OPTIONS,
                    )?,
                    expected.clone(),
                )
            };
            let target = Field::new("items", expected.data_type().clone(), true);
            assert!(can_cast_field_with_schema_evolution(
                &Field::new("items", source.data_type().clone(), true),
                &target,
                StructFieldMatching::FieldId,
                SchemaEvolutionCastMode::Strict,
            )?);
            let actual = cast_array_with_schema_evolution(
                &source,
                &target,
                &DEFAULT_CAST_OPTIONS,
                StructFieldMatching::FieldId,
            )?;
            assert_eq!(actual.to_data(), expected.to_data());
        }
        Ok(())
    }

    #[test]
    fn list_offset_width_cast_checks_element_nullability() -> Result<()> {
        let optional = Arc::new(Field::new("element", DataType::Int64, true));
        let required = Arc::new(Field::new("element", DataType::Int64, false));

        for (source_type, target_type) in [
            (
                DataType::List(optional.clone()),
                DataType::LargeList(required.clone()),
            ),
            (
                DataType::LargeList(optional.clone()),
                DataType::List(required.clone()),
            ),
        ] {
            assert!(can_cast_field_with_schema_evolution(
                &Field::new("items", source_type, true),
                &Field::new("items", target_type, true),
                StructFieldMatching::FieldId,
                SchemaEvolutionCastMode::Strict,
            )?);
        }

        // Nullable -> non-nullable list cast succeeds when there are no null elements.
        let valid_list: ArrayRef = Arc::new(ListArray::try_new(
            optional.clone(),
            OffsetBuffer::new(vec![0_i32, 2].into()),
            Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
            None,
        )?);
        let casted = cast_array_with_schema_evolution(
            &valid_list,
            &Field::new("items", DataType::LargeList(required.clone()), false),
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::FieldId,
        )?;
        assert_eq!(casted.data_type(), &DataType::LargeList(required.clone()));

        let valid_large_list: ArrayRef = Arc::new(LargeListArray::try_new(
            optional.clone(),
            OffsetBuffer::new(vec![0_i64, 2].into()),
            Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
            None,
        )?);
        let casted = cast_array_with_schema_evolution(
            &valid_large_list,
            &Field::new("items", DataType::List(required.clone()), false),
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::FieldId,
        )?;
        assert_eq!(casted.data_type(), &DataType::List(required.clone()));

        // Nullable -> non-nullable list cast returns a clean error (no panic) on null elements.
        let null_elem_list: ArrayRef = Arc::new(ListArray::try_new(
            optional.clone(),
            OffsetBuffer::new(vec![0_i32, 2].into()),
            Arc::new(Int64Array::from(vec![Some(1), None])),
            None,
        )?);
        assert!(
            cast_array_with_schema_evolution(
                &null_elem_list,
                &Field::new("items", DataType::LargeList(required.clone()), true),
                &DEFAULT_CAST_OPTIONS,
                StructFieldMatching::FieldId,
            )
            .is_err()
        );

        let null_elem_large_list: ArrayRef = Arc::new(LargeListArray::try_new(
            optional,
            OffsetBuffer::new(vec![0_i64, 2].into()),
            Arc::new(Int64Array::from(vec![Some(1), None])),
            None,
        )?);
        assert!(
            cast_array_with_schema_evolution(
                &null_elem_large_list,
                &Field::new("items", DataType::List(required), true),
                &DEFAULT_CAST_OPTIONS,
                StructFieldMatching::FieldId,
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn list_offset_width_cast_rejects_overflow() {
        let length = i64::from(i32::MAX) + 1;
        let element = Arc::new(Field::new("element", DataType::Null, true));
        let source: ArrayRef = Arc::new(LargeListArray::new(
            element.clone(),
            OffsetBuffer::new(vec![0, length].into()),
            Arc::new(datafusion::arrow::array::NullArray::new(length as usize)),
            None,
        ));
        let error = cast_array_with_schema_evolution(
            &source,
            &Field::new("items", DataType::List(element), true),
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::FieldId,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            DataFusionError::ArrowError(error, _)
                if matches!(*error, datafusion::arrow::error::ArrowError::ComputeError(ref message)
                    if message.starts_with("Offset overflow"))
        ));
    }

    #[test]
    fn generic_default_matches_nested_fields_by_name() -> Result<()> {
        let source_by_name = field_with_id("logical", PARQUET_FIELD_ID_META_KEY, 2);
        let source_by_id = field_with_id("old_name", PARQUET_FIELD_ID_META_KEY, 1);
        let source = Arc::new(StructArray::new(
            vec![source_by_name, source_by_id].into(),
            vec![
                Arc::new(Int64Array::from(vec![Some(20)])),
                Arc::new(Int64Array::from(vec![Some(10)])),
            ],
            None,
        )) as ArrayRef;
        let target_child = field_with_id("logical", "delta.columnMapping.id", 1);
        let target_field = Field::new("root", DataType::Struct(vec![target_child].into()), true);

        let casted = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::default(),
        )?;
        let casted = casted
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct array");
        assert_eq!(
            casted
                .column_by_name("logical")
                .expect("logical")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .value(0),
            20,
        );
        Ok(())
    }

    #[test]
    fn generic_name_mode_rejects_structs_without_field_overlap() {
        let source = Arc::new(StructArray::new(
            vec![Arc::new(Field::new("old", DataType::Int64, true))].into(),
            vec![Arc::new(Int64Array::from(vec![Some(10)]))],
            None,
        )) as ArrayRef;
        let target_field = Field::new(
            "root",
            DataType::Struct(vec![Arc::new(Field::new("new", DataType::Int64, true))].into()),
            true,
        );

        let error = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )
        .expect_err("zero-overlap name-based structs must fail");

        assert!(error.to_string().contains("no field name overlap"));
    }

    #[test]
    fn relaxed_timezone_cast_scales_without_shifting_values() -> Result<()> {
        let source = Arc::new(TimestampMillisecondArray::from(vec![Some(1_000)])) as ArrayRef;
        let target = Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("Europe/Amsterdam"))),
            true,
        );

        let casted = cast_array_with_schema_evolution_relaxed_tz(
            &source,
            &target,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;
        let timestamp = casted
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("timestamp");

        assert_eq!(timestamp.value(0), 1_000_000);
        assert_eq!(timestamp.data_type(), target.data_type());
        Ok(())
    }

    #[test]
    fn identical_schema_evolution_reuses_array() -> Result<()> {
        let source = Arc::new(Int64Array::from(vec![Some(10), None])) as ArrayRef;
        let target = Field::new("value", DataType::Int64, true);

        let casted = cast_array_with_schema_evolution_relaxed_tz(
            &source,
            &target,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;

        assert!(Arc::ptr_eq(&source, &casted));
        Ok(())
    }

    #[test]
    fn relaxed_timezone_cast_recurses_into_structs() -> Result<()> {
        let source_child = Arc::new(Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
            true,
        ));
        let source = Arc::new(StructArray::new(
            vec![Arc::clone(&source_child)].into(),
            vec![Arc::new(
                TimestampMillisecondArray::from(vec![Some(1_000)]).with_timezone("UTC"),
            )],
            None,
        )) as ArrayRef;
        let target_child = Arc::new(Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("Europe/Amsterdam"))),
            true,
        ));
        let target = Field::new(
            "root",
            DataType::Struct(vec![Arc::clone(&target_child)].into()),
            true,
        );

        let casted = cast_array_with_schema_evolution_relaxed_tz(
            &source,
            &target,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;
        let casted = casted
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct");
        let timestamp = casted
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("timestamp");

        assert_eq!(timestamp.value(0), 1_000_000);
        assert_eq!(timestamp.data_type(), target_child.data_type());
        Ok(())
    }

    #[test]
    fn name_mode_does_not_fallback_to_id_or_logical_name() -> Result<()> {
        let source_child = field_with_id("logical", PARQUET_FIELD_ID_META_KEY, 1);
        let source = Arc::new(StructArray::new(
            vec![source_child].into(),
            vec![Arc::new(Int64Array::from(vec![Some(10)]))],
            None,
        )) as ArrayRef;
        let target_child = Arc::new(Field::new("logical", DataType::Int64, true).with_metadata(
            HashMap::from([
                (
                    DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY.to_string(),
                    "different-physical-name".to_string(),
                ),
                ("delta.columnMapping.id".to_string(), "1".to_string()),
            ]),
        ));
        let target_field = Field::new("root", DataType::Struct(vec![target_child].into()), true);

        let casted = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::PhysicalName,
        )?;
        let casted = casted
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct array");

        assert!(casted.column(0).is_null(0));
        Ok(())
    }

    #[test]
    fn missing_non_nullable_mapped_field_is_rejected() {
        let source = Arc::new(StructArray::new(
            vec![Arc::new(Field::new("other", DataType::Int64, true))].into(),
            vec![Arc::new(Int64Array::from(vec![Some(10)]))],
            None,
        )) as ArrayRef;
        let target_child = Arc::new(
            Field::new("required", DataType::Int64, false).with_metadata(HashMap::from([(
                DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "required-physical".to_string(),
            )])),
        );
        let target_field = Field::new("root", DataType::Struct(vec![target_child].into()), true);

        let error = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::PhysicalName,
        )
        .expect_err("missing non-nullable field must fail");

        assert!(
            error
                .to_string()
                .contains("target field 'required' is non-nullable")
        );
    }

    #[test]
    fn map_entry_wrappers_match_by_name_in_physical_name_mode() -> Result<()> {
        let source_value = Arc::new(Field::new(
            "value",
            DataType::Struct(vec![Arc::new(Field::new("col-a", DataType::Int64, true))].into()),
            true,
        ));
        let source = Field::new(
            "attrs",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new("key", DataType::Utf8, false)),
                            source_value,
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            true,
        );

        let target_value_child = Arc::new(Field::new("a", DataType::Int64, true).with_metadata(
            HashMap::from([(
                DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "col-a".to_string(),
            )]),
        ));
        let target = Field::new(
            "attrs",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new("key", DataType::Utf8, false)),
                            Arc::new(Field::new(
                                "value",
                                DataType::Struct(vec![target_value_child].into()),
                                true,
                            )),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            true,
        );

        assert!(can_cast_field_with_schema_evolution(
            &source,
            &target,
            StructFieldMatching::PhysicalName,
            SchemaEvolutionCastMode::Strict,
        )?);
        Ok(())
    }

    #[test]
    fn cast_struct_field_by_physical_name_before_logical_name() -> Result<()> {
        let source = Arc::new(StructArray::new(
            vec![
                Arc::new(Field::new("rate", DataType::Int64, true)),
                Arc::new(Field::new("col-rate", DataType::Int64, true)),
            ]
            .into(),
            vec![
                Arc::new(Int64Array::from(vec![Some(10)])),
                Arc::new(Int64Array::from(vec![Some(20)])),
            ],
            None,
        )) as ArrayRef;
        let target_child = Arc::new(Field::new("rate", DataType::Int64, true).with_metadata(
            HashMap::from([(
                DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "col-rate".to_string(),
            )]),
        ));
        let target_field = Field::new("root", DataType::Struct(vec![target_child].into()), true);

        let casted = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::PhysicalName,
        )?;
        let casted = casted
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct array");

        assert_eq!(
            casted
                .column_by_name("rate")
                .expect("rate")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .value(0),
            20,
        );
        Ok(())
    }

    #[test]
    fn cast_array_unshreds_variant_without_value_field() -> Result<()> {
        let metadata = BinaryViewArray::from_iter_values(vec![&[0x01, 0x00, 0x00][..]]);
        let typed_value = Int64Array::from(vec![Some(42)]);
        let source = Arc::new(StructArray::new(
            vec![
                Arc::new(Field::new("metadata", DataType::BinaryView, false)),
                Arc::new(Field::new("typed_value", DataType::Int64, true)),
            ]
            .into(),
            vec![Arc::new(metadata), Arc::new(typed_value)],
            None,
        )) as ArrayRef;
        let source_field = Field::new("payload", source.data_type().clone(), true);
        let target_field = variant_field("payload");

        assert!(can_cast_field_with_schema_evolution(
            &source_field,
            &target_field,
            StructFieldMatching::PhysicalName,
            SchemaEvolutionCastMode::Strict,
        )?);
        let casted = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::PhysicalName,
        )?;

        assert_eq!(casted.data_type(), target_field.data_type());
        let json = variant_to_json(&casted)?;
        assert_eq!(json.value(0), "42");
        Ok(())
    }

    #[test]
    fn cast_array_unshreds_nested_variant() -> Result<()> {
        let json =
            Arc::new(StringArray::from(vec![Some(r#"{"id":1,"name":"alice"}"#)])) as ArrayRef;
        let variant = json_to_variant(&json)?;
        let shredding_type = DataType::Struct(
            vec![
                Field::new("id", DataType::Int64, true),
                Field::new("name", DataType::Utf8, true),
            ]
            .into(),
        );
        let shredded = shred_variant(&variant, &shredding_type)?;
        let source_payload = Arc::new(shredded.into_inner()) as ArrayRef;
        let source = Arc::new(StructArray::new(
            vec![Arc::new(Field::new(
                "payload",
                source_payload.data_type().clone(),
                true,
            ))]
            .into(),
            vec![source_payload],
            None,
        )) as ArrayRef;
        let target_payload = Arc::new(variant_field("payload"));
        let target_field = Field::new("root", DataType::Struct(vec![target_payload].into()), true);

        let casted = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;
        let casted_struct = casted
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("struct array");
        let payload = casted_struct
            .column_by_name("payload")
            .expect("payload column");
        let json = variant_to_json(payload)?;
        let value: serde_json::Value = serde_json::from_str(json.value(0)).unwrap();

        assert_eq!(value, serde_json::json!({"id": 1, "name": "alice"}));
        Ok(())
    }

    #[test]
    fn cast_array_unshreds_list_element_variant() -> Result<()> {
        let json = Arc::new(StringArray::from(vec![Some("42")])) as ArrayRef;
        let variant = json_to_variant(&json)?;
        let shredded = shred_variant(&variant, &DataType::Int64)?;
        let source_values = Arc::new(shredded.into_inner()) as ArrayRef;
        let source = Arc::new(ListArray::new(
            Arc::new(Field::new(
                "element",
                source_values.data_type().clone(),
                true,
            )),
            OffsetBuffer::new(vec![0_i32, 1].into()),
            source_values,
            None,
        )) as ArrayRef;
        let target_field = Field::new(
            "items",
            DataType::List(Arc::new(variant_field("element"))),
            true,
        );

        let casted = cast_array_with_schema_evolution(
            &source,
            &target_field,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;
        let casted_list = casted
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("list array");
        let json = variant_to_json(casted_list.values())?;

        assert_eq!(json.value(0), "42");
        Ok(())
    }

    #[test]
    fn nullable_to_non_nullable_primitives_and_decimals() -> Result<()> {
        let target_i64 = Field::new("c", DataType::Int64, false);
        let clean_i32: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2)]));
        let casted = cast_by_name(&clean_i32, &target_i64)?;
        assert_eq!(
            casted.as_primitive::<Int64Type>().values().as_ref(),
            &[1, 2]
        );
        let dirty_i32: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let err = cast_by_name(&dirty_i32, &target_i64).unwrap_err();
        assert!(err.to_string().contains("declared as non-nullable"));

        let clean_dec: ArrayRef =
            Arc::new(Decimal128Array::from(vec![Some(1234)]).with_precision_and_scale(10, 2)?);
        let target_dec = Field::new("d", DataType::Decimal128(18, 2), false);
        let casted = cast_by_name(&clean_dec, &target_dec)?;
        assert_eq!(casted.data_type(), &DataType::Decimal128(18, 2));

        assert!(!can_cast_field_with_schema_evolution(
            &Field::new("n", DataType::Null, true),
            &Field::new("n", DataType::Int64, false),
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )?);
        Ok(())
    }

    #[test]
    fn nullable_to_non_nullable_struct_and_masked_nulls() -> Result<()> {
        let source_struct_fields: Fields = vec![
            Field::new(
                "y",
                DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("z", DataType::Int32, true),
        ]
        .into();
        let target_struct_fields: Fields = vec![
            Field::new(
                "y",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("America/New_York"))),
                false,
            ),
            Field::new("z", DataType::Int64, false),
        ]
        .into();
        let clean_struct: ArrayRef = Arc::new(StructArray::try_new(
            source_struct_fields.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![Some(1_000)]).with_timezone("UTC")),
                Arc::new(Int32Array::from(vec![Some(7)])),
            ],
            None,
        )?);
        let target_non_null_struct =
            Field::new("c", DataType::Struct(target_struct_fields.clone()), false);
        let casted = cast_array_with_schema_evolution_relaxed_tz(
            &clean_struct,
            &target_non_null_struct,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;
        assert_eq!(casted.data_type(), target_non_null_struct.data_type());

        let all_null_struct: ArrayRef = Arc::new(StructArray::try_new(
            source_struct_fields.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![None]).with_timezone("UTC")),
                Arc::new(Int32Array::from(vec![None])),
            ],
            Some(NullBuffer::from(vec![false])),
        )?);
        assert!(
            cast_array_with_schema_evolution_relaxed_tz(
                &all_null_struct,
                &target_non_null_struct,
                &DEFAULT_CAST_OPTIONS,
                StructFieldMatching::Name,
            )
            .is_err()
        );

        let masked_struct: ArrayRef = Arc::new(StructArray::try_new(
            source_struct_fields.clone(),
            vec![
                Arc::new(
                    TimestampMillisecondArray::from(vec![Some(1_000), None]).with_timezone("UTC"),
                ),
                Arc::new(Int32Array::from(vec![Some(7), None])),
            ],
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let target_nullable_struct = Field::new("c", DataType::Struct(target_struct_fields), true);
        let casted = cast_array_with_schema_evolution_relaxed_tz(
            &masked_struct,
            &target_nullable_struct,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;
        assert!(casted.is_null(1));

        let unmasked_struct: ArrayRef = Arc::new(StructArray::try_new(
            source_struct_fields,
            vec![
                Arc::new(
                    TimestampMillisecondArray::from(vec![Some(1_000), Some(2_000)])
                        .with_timezone("UTC"),
                ),
                Arc::new(Int32Array::from(vec![Some(7), None])),
            ],
            None,
        )?);
        assert!(
            cast_array_with_schema_evolution_relaxed_tz(
                &unmasked_struct,
                &target_nullable_struct,
                &DEFAULT_CAST_OPTIONS,
                StructFieldMatching::Name,
            )
            .is_err()
        );

        // Nested Struct<inner: Struct<x: INT NOT NULL> NOT NULL> NULL where outer is NULL at row 0.
        let inner_src_fields: Fields = vec![Field::new("x", DataType::Int32, true)].into();
        let inner_tgt_fields: Fields = vec![Field::new("x", DataType::Int64, false)].into();
        let inner_arr: ArrayRef = Arc::new(StructArray::try_new(
            inner_src_fields.clone(),
            vec![Arc::new(Int32Array::from(vec![None, Some(42)]))],
            None,
        )?);
        let outer_masked: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new(
                "inner",
                DataType::Struct(inner_src_fields.clone()),
                true,
            )]
            .into(),
            vec![inner_arr.clone()],
            Some(NullBuffer::from(vec![false, true])),
        )?);
        let outer_target = Field::new(
            "outer",
            DataType::Struct(
                vec![Field::new(
                    "inner",
                    DataType::Struct(inner_tgt_fields.clone()),
                    false,
                )]
                .into(),
            ),
            true,
        );
        let casted_outer = cast_by_name(&outer_masked, &outer_target)?;
        assert!(casted_outer.is_null(0));
        assert!(!casted_outer.is_null(1));

        // Same inner array with unmasked outer row 0 must fail cleanly.
        let outer_unmasked: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new(
                "inner",
                DataType::Struct(inner_src_fields),
                true,
            )]
            .into(),
            vec![inner_arr],
            None,
        )?);
        assert!(cast_by_name(&outer_unmasked, &outer_target).is_err());

        // Struct<ree: RunEndEncoded<Int32, Int64 NOT NULL> NULL> NULL with masked row 0.
        let ree_arr: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2]),
            &Int32Array::from(vec![None, Some(42)]),
        )?);
        let struct_with_ree: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("ree", ree_arr.data_type().clone(), true)].into(),
            vec![ree_arr],
            Some(NullBuffer::from(vec![false, true])),
        )?);
        let target_struct_ree = Field::new(
            "outer",
            DataType::Struct(
                vec![Field::new(
                    "ree",
                    DataType::RunEndEncoded(
                        Arc::new(Field::new("run_ends", DataType::Int32, false)),
                        Arc::new(Field::new("values", DataType::Int64, false)),
                    ),
                    true,
                )]
                .into(),
            ),
            true,
        );
        let casted_ree_struct = cast_by_name(&struct_with_ree, &target_struct_ree)?;
        assert!(casted_ree_struct.is_null(0));

        // Struct<u: Union<0: Int64 NOT NULL, 1: Utf8> NULL> NULL with masked row 0.
        let union_arr: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, true))),
                (1, Arc::new(Field::new("s", DataType::Utf8, true))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![None])),
                Arc::new(StringArray::from(vec![Some("ok")])),
            ],
        )?);
        let struct_with_union: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("u", union_arr.data_type().clone(), true)].into(),
            vec![union_arr],
            Some(NullBuffer::from(vec![false, true])),
        )?);
        let target_struct_union = Field::new(
            "outer",
            DataType::Struct(
                vec![Field::new(
                    "u",
                    DataType::Union(
                        [
                            (0, Arc::new(Field::new("i", DataType::Int64, false))),
                            (1, Arc::new(Field::new("s", DataType::Utf8, true))),
                        ]
                        .into_iter()
                        .collect(),
                        UnionMode::Dense,
                    ),
                    true,
                )]
                .into(),
            ),
            true,
        );
        let casted_union_struct = cast_by_name(&struct_with_union, &target_struct_union)?;
        assert!(casted_union_struct.is_null(0));

        // Sparse Union<0: Struct<x: INT NOT NULL>, 1: Int32> with null in inactive arm 0 slot.
        let inactive_struct_arm: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("x", DataType::Int32, true)].into(),
            vec![Arc::new(Int32Array::from(vec![None, Some(9)]))],
            None,
        )?);
        let sparse_union_with_struct: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (
                    0,
                    Arc::new(Field::new(
                        "s",
                        inactive_struct_arm.data_type().clone(),
                        true,
                    )),
                ),
                (1, Arc::new(Field::new("i", DataType::Int32, true))),
            ]
            .into_iter()
            .collect(),
            vec![1, 0].into(),
            None,
            vec![
                inactive_struct_arm,
                Arc::new(Int32Array::from(vec![Some(100), None])),
            ],
        )?);
        let target_sparse_union_struct = Field::new(
            "u",
            DataType::Union(
                [
                    (
                        0,
                        Arc::new(Field::new("s", DataType::Struct(inner_tgt_fields), false)),
                    ),
                    (1, Arc::new(Field::new("i", DataType::Int64, false))),
                ]
                .into_iter()
                .collect(),
                UnionMode::Sparse,
            ),
            false,
        );
        assert!(cast_by_name(&sparse_union_with_struct, &target_sparse_union_struct).is_ok());

        Ok(())
    }

    #[test]
    fn nullable_to_non_nullable_lists_and_maps() -> Result<()> {
        // FixedSizeList (valid, masked null, unmasked null, and degenerate size 0)
        let fsl_src_elem = Arc::new(Field::new("item", DataType::Int32, true));
        let fsl_tgt_elem = Arc::new(Field::new("item", DataType::Int64, false));
        let fsl_masked: ArrayRef = Arc::new(FixedSizeListArray::try_new(
            fsl_src_elem.clone(),
            2,
            Arc::new(Int32Array::from(vec![Some(1), Some(2), None, None])),
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let casted = cast_by_name(
            &fsl_masked,
            &Field::new(
                "fsl",
                DataType::FixedSizeList(fsl_tgt_elem.clone(), 2),
                true,
            ),
        )?;
        assert!(casted.is_null(1));
        let fsl_dirty: ArrayRef = Arc::new(FixedSizeListArray::try_new(
            fsl_src_elem.clone(),
            2,
            Arc::new(Int32Array::from(vec![Some(1), None])),
            None,
        )?);
        assert!(
            cast_by_name(
                &fsl_dirty,
                &Field::new(
                    "fsl",
                    DataType::FixedSizeList(fsl_tgt_elem.clone(), 2),
                    true
                ),
            )
            .is_err()
        );

        // Degenerate FixedSizeList(_, 0) preserves non-zero row count.
        let fsl_zero: ArrayRef = Arc::new(FixedSizeListArray::try_new_with_length(
            fsl_src_elem,
            0,
            Arc::new(Int32Array::from(Vec::<Option<i32>>::new())),
            None,
            3,
        )?);
        let casted_zero = cast_by_name(
            &fsl_zero,
            &Field::new("fsl0", DataType::FixedSizeList(fsl_tgt_elem, 0), false),
        )?;
        assert_eq!(casted_zero.len(), 3);

        // Map with non-nullable value field
        let src_map_entries = StructArray::try_new(
            vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(Int32Array::from(vec![None])),
            ],
            None,
        )?;
        let dirty_map: ArrayRef = Arc::new(MapArray::try_new(
            Arc::new(Field::new(
                "entries",
                src_map_entries.data_type().clone(),
                false,
            )),
            OffsetBuffer::new(vec![0_i32, 1].into()),
            src_map_entries,
            None,
            false,
        )?);
        let tgt_map = Field::new(
            "m",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Int64, false),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            true,
        );
        assert!(cast_by_name(&dirty_map, &tgt_map).is_err());

        // ListView & LargeListView (valid + null element error)
        let lv_clean: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![0_i32]),
            ScalarBuffer::from(vec![2_i32]),
            Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            None,
        )?);
        let lv_target = Field::new(
            "lv",
            DataType::ListView(Arc::new(Field::new("item", DataType::Int64, false))),
            false,
        );
        assert!(cast_by_name(&lv_clean, &lv_target).is_ok());
        let lv_dirty: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![0_i32]),
            ScalarBuffer::from(vec![2_i32]),
            Arc::new(Int32Array::from(vec![Some(1), None])),
            None,
        )?);
        assert!(cast_by_name(&lv_dirty, &lv_target).is_err());
        let llv_dirty: ArrayRef = Arc::new(LargeListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![0_i64]),
            ScalarBuffer::from(vec![2_i64]),
            Arc::new(Int32Array::from(vec![Some(1), None])),
            None,
        )?);
        assert!(
            cast_by_name(
                &llv_dirty,
                &Field::new(
                    "llv",
                    DataType::LargeListView(Arc::new(Field::new("item", DataType::Int64, false))),
                    false,
                ),
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn sliced_list_list_view_and_map_ignore_unreferenced_backing_nulls() -> Result<()> {
        let src_item = Arc::new(Field::new("item", DataType::Int32, true));
        let tgt_item = Arc::new(Field::new("item", DataType::Int64, false));
        let values: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(1), Some(2)]));

        // List [[NULL], [1, 2]].slice(1, 1) -> [[1, 2]]
        let list = ListArray::try_new(
            src_item.clone(),
            OffsetBuffer::from_lengths([1, 2]),
            values.clone(),
            None,
        )?;
        let sliced_list: ArrayRef = Arc::new(list.slice(1, 1));
        let casted_list = cast_by_name(
            &sliced_list,
            &Field::new("l", DataType::List(tgt_item.clone()), false),
        )?;
        assert_eq!(casted_list.len(), 1);
        assert_eq!(
            casted_list
                .as_list::<i32>()
                .value(0)
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[1, 2]
        );

        // LargeList [[NULL], [1, 2]].slice(1, 1)
        let large_list = LargeListArray::try_new(
            src_item.clone(),
            OffsetBuffer::from_lengths([1, 2]),
            values.clone(),
            None,
        )?;
        let sliced_large_list: ArrayRef = Arc::new(large_list.slice(1, 1));
        let casted_large_list = cast_by_name(
            &sliced_large_list,
            &Field::new("ll", DataType::LargeList(tgt_item.clone()), false),
        )?;
        assert_eq!(casted_large_list.len(), 1);
        assert_eq!(
            casted_large_list
                .as_list::<i64>()
                .value(0)
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[1, 2]
        );

        // ListView [[NULL], [1, 2]].slice(1, 1)
        let list_view = ListViewArray::try_new(
            src_item.clone(),
            ScalarBuffer::from(vec![0_i32, 1]),
            ScalarBuffer::from(vec![1_i32, 2]),
            values.clone(),
            None,
        )?;
        let sliced_lv: ArrayRef = Arc::new(list_view.slice(1, 1));
        let casted_lv = cast_by_name(
            &sliced_lv,
            &Field::new("lv", DataType::ListView(tgt_item.clone()), false),
        )?;
        assert_eq!(casted_lv.len(), 1);
        assert_eq!(
            casted_lv
                .as_list_view::<i32>()
                .value(0)
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[1, 2]
        );

        // LargeListView [[NULL], [1, 2]].slice(1, 1)
        let large_list_view = LargeListViewArray::try_new(
            src_item,
            ScalarBuffer::from(vec![0_i64, 1]),
            ScalarBuffer::from(vec![1_i64, 2]),
            values,
            None,
        )?;
        let sliced_llv: ArrayRef = Arc::new(large_list_view.slice(1, 1));
        let casted_llv = cast_by_name(
            &sliced_llv,
            &Field::new("llv", DataType::LargeListView(tgt_item), false),
        )?;
        assert_eq!(casted_llv.len(), 1);
        assert_eq!(
            casted_llv
                .as_list_view::<i64>()
                .value(0)
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[1, 2]
        );

        // Map [{k0: NULL}, {k1: 1, k2: 2}].slice(1, 1)
        let map_entries = StructArray::try_new(
            vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec!["k0", "k1", "k2"])),
                Arc::new(Int32Array::from(vec![None, Some(1), Some(2)])),
            ],
            None,
        )?;
        let map = MapArray::try_new(
            Arc::new(Field::new(
                "entries",
                map_entries.data_type().clone(),
                false,
            )),
            OffsetBuffer::from_lengths([1, 2]),
            map_entries,
            None,
            false,
        )?;
        let sliced_map: ArrayRef = Arc::new(map.slice(1, 1));
        let tgt_map = Field::new(
            "m",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Int64, false),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            false,
        );
        let casted_map = cast_by_name(&sliced_map, &tgt_map)?;
        assert_eq!(casted_map.len(), 1);
        assert_eq!(casted_map.as_map().entries().len(), 2);
        Ok(())
    }

    #[test]
    fn nullable_to_non_nullable_dict_ree_and_unions() -> Result<()> {
        // 1. Dictionary (valid, key null, referenced value null, unreferenced null, Dictionary(_, Union/Struct))
        let dict_clean: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(1), Some(1)]),
            Arc::new(Int32Array::from(vec![None, Some(10)])),
        )?);
        let dict_target = Field::new(
            "dict",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64)),
            false,
        );
        // Unreferenced slot 0 is NULL, referenced slot 1 is 10 -> valid for NOT NULL target!
        assert!(cast_by_name(&dict_clean, &dict_target).is_ok());

        let dict_key_null: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![None]),
            Arc::new(Int32Array::from(vec![Some(10)])),
        )?);
        assert!(cast_by_name(&dict_key_null, &dict_target).is_err());

        let dict_val_null: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0)]),
            Arc::new(Int32Array::from(vec![None])),
        )?);
        assert!(cast_by_name(&dict_val_null, &dict_target).is_err());

        // Dictionary(Int32, Union) and Dictionary(Int32, Struct) evolution
        let union_vals: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, false))),
                (1, Arc::new(Field::new("s", DataType::Utf8, false))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["ok"])),
            ],
        )?);
        let dict_union: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            union_vals,
        )?);
        let target_dict_union = Field::new(
            "du",
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Union(
                    [
                        (0, Arc::new(Field::new("i", DataType::Int64, true))),
                        (1, Arc::new(Field::new("s", DataType::Utf8, true))),
                    ]
                    .into_iter()
                    .collect(),
                    UnionMode::Dense,
                )),
            ),
            true,
        );
        assert!(can_cast_field_with_schema_evolution(
            &Field::new("du", dict_union.data_type().clone(), false),
            &target_dict_union,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )?);
        let casted_du = cast_by_name(&dict_union, &target_dict_union)?;
        assert_eq!(casted_du.data_type(), target_dict_union.data_type());

        let dict_struct_vals: ArrayRef = Arc::new(StructArray::try_new(
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from(vec![None, Some(5)])),
                Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            ],
            None,
        )?);
        // Slot 0 has a=NULL (unreferenced), slot 1 has a=5 (referenced).
        let dict_struct: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(1)]),
            dict_struct_vals,
        )?);
        let target_dict_struct = Field::new(
            "ds",
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Struct(
                    vec![Field::new("a", DataType::Int64, false)].into(),
                )),
            ),
            false,
        );
        assert!(cast_by_name(&dict_struct, &target_dict_struct).is_ok());

        // 2. RunEndEncoded (valid preserving custom field names, null error, and non-REE -> REE)
        let ree_clean: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 4]),
            &Int32Array::from(vec![Some(10), Some(20)]),
        )?);
        let ree_target = Field::new(
            "ree",
            DataType::RunEndEncoded(
                Arc::new(Field::new("ends", DataType::Int32, false)),
                Arc::new(Field::new("vals", DataType::Int64, false)),
            ),
            false,
        );
        let casted_ree = cast_by_name(&ree_clean, &ree_target)?;
        assert_eq!(casted_ree.data_type(), ree_target.data_type());
        let ree_dirty: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 4]),
            &Int32Array::from(vec![Some(10), None]),
        )?);
        assert!(cast_by_name(&ree_dirty, &ree_target).is_err());

        // Non-REE -> RunEndEncoded with non-nullable values field rejects nulls even when outer field is nullable.
        let non_ree_dirty: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let ree_nullable_outer = Field::new(
            "ree",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Int32, false)),
            ),
            true,
        );
        assert!(cast_by_name(&non_ree_dirty, &ree_nullable_outer).is_err());

        // 3. Union (Dense & Sparse: widening, narrowing, inactive null, and same-DataType active null)
        let dense_clean: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, true))),
                (1, Arc::new(Field::new("s", DataType::Utf8, true))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![Some(7)])),
                Arc::new(StringArray::from(vec![Some("ok")])),
            ],
        )?);
        let dense_non_null_target = Field::new(
            "u",
            DataType::Union(
                [
                    (0, Arc::new(Field::new("i", DataType::Int64, false))),
                    (1, Arc::new(Field::new("s", DataType::Utf8, false))),
                ]
                .into_iter()
                .collect(),
                UnionMode::Dense,
            ),
            false,
        );
        let casted_union = cast_by_name(&dense_clean, &dense_non_null_target)?;
        assert_eq!(casted_union.data_type(), dense_non_null_target.data_type());
        let dense_dirty: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, true))),
                (1, Arc::new(Field::new("s", DataType::Utf8, true))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![None])),
                Arc::new(StringArray::from(vec![Some("ok")])),
            ],
        )?);
        assert!(cast_by_name(&dense_dirty, &dense_non_null_target).is_err());

        // Same-DataType UnionArray with non-nullable arm holding an active null must still fail!
        let same_type_dirty_union: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, false))),
                (1, Arc::new(Field::new("s", DataType::Utf8, true))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![None])),
                Arc::new(StringArray::from(vec![Some("ok")])),
            ],
        )?);
        let same_type_target = Field::new("u", same_type_dirty_union.data_type().clone(), true);
        assert!(cast_by_name(&same_type_dirty_union, &same_type_target).is_err());

        let sparse_inactive_null: ArrayRef = Arc::new(UnionArray::try_new(
            [
                (0, Arc::new(Field::new("i", DataType::Int32, true))),
                (1, Arc::new(Field::new("s", DataType::Utf8, true))),
            ]
            .into_iter()
            .collect(),
            vec![0, 1].into(),
            None,
            vec![
                Arc::new(Int32Array::from(vec![Some(7), None])),
                Arc::new(StringArray::from(vec![None, Some("ok")])),
            ],
        )?);
        let sparse_non_null_target = Field::new(
            "u_sparse",
            DataType::Union(
                [
                    (0, Arc::new(Field::new("i", DataType::Int64, false))),
                    (1, Arc::new(Field::new("s", DataType::Utf8, false))),
                ]
                .into_iter()
                .collect(),
                UnionMode::Sparse,
            ),
            false,
        );
        assert!(cast_by_name(&sparse_inactive_null, &sparse_non_null_target).is_ok());
        Ok(())
    }

    #[test]
    fn null_source_casts_to_all_nullable_container_types() -> Result<()> {
        let null_source: ArrayRef = Arc::new(NullArray::new(2));
        let item = Arc::new(Field::new("item", DataType::Int32, true));
        let targets = vec![
            Field::new("l", DataType::List(item.clone()), true),
            Field::new("ll", DataType::LargeList(item.clone()), true),
            Field::new("fsl", DataType::FixedSizeList(item.clone(), 2), true),
            Field::new("lv", DataType::ListView(item.clone()), true),
            Field::new("llv", DataType::LargeListView(item.clone()), true),
            Field::new(
                "m",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("key", DataType::Utf8, false),
                                Field::new("value", DataType::Int32, true),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                true,
            ),
            Field::new(
                "d",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "ree",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("ends", DataType::Int32, false)),
                    Arc::new(Field::new("vals", DataType::Int32, true)),
                ),
                true,
            ),
            Field::new(
                "u_dense",
                DataType::Union(
                    [
                        (0, Arc::new(Field::new("i", DataType::Int32, false))),
                        (1, Arc::new(Field::new("s", DataType::Utf8, true))),
                    ]
                    .into_iter()
                    .collect(),
                    UnionMode::Dense,
                ),
                true,
            ),
            Field::new(
                "u_sparse",
                DataType::Union(
                    [
                        (0, Arc::new(Field::new("i", DataType::Int32, false))),
                        (1, Arc::new(Field::new("s", DataType::Utf8, true))),
                    ]
                    .into_iter()
                    .collect(),
                    UnionMode::Sparse,
                ),
                true,
            ),
        ];

        for target in targets {
            assert!(can_cast_field_with_schema_evolution(
                &Field::new("n", DataType::Null, true),
                &target,
                StructFieldMatching::Name,
                SchemaEvolutionCastMode::Strict,
            )?);
            let casted = cast_by_name(&null_source, &target)?;
            assert_eq!(casted.data_type(), target.data_type());
            assert_eq!(casted.len(), 2);
            assert_eq!(casted.logical_null_count(), 2);
        }

        // Union with no nullable fields and REE with non-nullable values cannot hold Null rows.
        let unnullable_union = Field::new(
            "u",
            DataType::Union(
                [(0, Arc::new(Field::new("i", DataType::Int32, false)))]
                    .into_iter()
                    .collect(),
                UnionMode::Dense,
            ),
            true,
        );
        assert!(!can_cast_field_with_schema_evolution(
            &Field::new("n", DataType::Null, true),
            &unnullable_union,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )?);
        assert!(cast_by_name(&null_source, &unnullable_union).is_err());

        let unnullable_ree = Field::new(
            "ree",
            DataType::RunEndEncoded(
                Arc::new(Field::new("ends", DataType::Int32, false)),
                Arc::new(Field::new("vals", DataType::Int32, false)),
            ),
            true,
        );
        assert!(!can_cast_field_with_schema_evolution(
            &Field::new("n", DataType::Null, true),
            &unnullable_ree,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )?);
        assert!(cast_by_name(&null_source, &unnullable_ree).is_err());
        Ok(())
    }

    #[test]
    fn same_type_non_nullable_column_is_not_wrapped_for_pruning_and_struct_narrowing_uses_evolution_cast()
    -> Result<()> {
        // Same-type nullable -> non-nullable leaves Column unwrapped so Parquet pruning works.
        let logical = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "s",
                DataType::Struct(vec![Field::new("a", DataType::Int32, false)].into()),
                false,
            ),
        ]));
        let physical = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new(
                "s",
                DataType::Struct(
                    vec![
                        Field::new("a", DataType::Int32, true),
                        Field::new("b", DataType::Int32, true),
                    ]
                    .into(),
                ),
                true,
            ),
        ]));
        let adapter = create_schema_evolution_adapter(
            logical,
            physical.clone(),
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::RelaxedTimezone,
        )?;
        let rewritten_id = adapter.rewrite(Arc::new(Column::new("id", 0)))?;
        assert!(rewritten_id.downcast_ref::<Column>().is_some());

        // Struct with nullable -> non-nullable child must NOT use DataFusion CastExpr
        // (which statically rejects nullable struct child -> non-nullable).
        let rewritten_s = adapter.rewrite(Arc::new(Column::new("s", 1)))?;
        assert!(
            rewritten_s
                .downcast_ref::<SchemaEvolutionCastColumnExpr>()
                .is_some()
        );
        let batch = RecordBatch::try_new(
            physical,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StructArray::try_new(
                    vec![
                        Field::new("a", DataType::Int32, true),
                        Field::new("b", DataType::Int32, true),
                    ]
                    .into(),
                    vec![
                        Arc::new(Int32Array::from(vec![10])),
                        Arc::new(Int32Array::from(vec![20])),
                    ],
                    None,
                )?),
            ],
        )?;
        let out = rewritten_s.evaluate(&batch)?.into_array(1)?;
        assert_eq!(
            out.as_struct()
                .column(0)
                .as_primitive::<Int32Type>()
                .value(0),
            10
        );
        Ok(())
    }

    #[test]
    fn null_cast_to_nested_union_ree_empty_union_and_ree_int16_overflow() -> Result<()> {
        let null_source: ArrayRef = Arc::new(NullArray::new(2));

        // 1. Nested Union/REE that cannot hold nulls must be rejected by both planner and runtime.
        let unnullable_inner_union = DataType::Union(
            [(0, Arc::new(Field::new("i", DataType::Int32, false)))]
                .into_iter()
                .collect(),
            UnionMode::Sparse,
        );
        let unnullable_inner_ree = DataType::RunEndEncoded(
            Arc::new(Field::new("ends", DataType::Int32, false)),
            Arc::new(Field::new("vals", DataType::Int32, false)),
        );
        let unnullable_targets = [
            Field::new(
                "u_nested_u",
                DataType::Union(
                    [(
                        0,
                        Arc::new(Field::new("inner", unnullable_inner_union.clone(), true)),
                    )]
                    .into_iter()
                    .collect(),
                    UnionMode::Sparse,
                ),
                true,
            ),
            Field::new(
                "u_nested_ree",
                DataType::Union(
                    [(0, Arc::new(Field::new("inner", unnullable_inner_ree, true)))]
                        .into_iter()
                        .collect(),
                    UnionMode::Dense,
                ),
                true,
            ),
            Field::new(
                "ree_nested_u",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("ends", DataType::Int32, false)),
                    Arc::new(Field::new("vals", unnullable_inner_union, true)),
                ),
                true,
            ),
        ];
        for target in unnullable_targets {
            assert!(!can_cast_field_with_schema_evolution(
                &Field::new("n", DataType::Null, true),
                &target,
                StructFieldMatching::Name,
                SchemaEvolutionCastMode::Strict,
            )?);
            assert!(cast_by_name(&null_source, &target).is_err());
        }

        // 2. Nested Union with a nullable second inner arm picks that arm and validates cleanly.
        for mode in [UnionMode::Sparse, UnionMode::Dense] {
            let inner_union = DataType::Union(
                [
                    (0, Arc::new(Field::new("i", DataType::Int32, false))),
                    (1, Arc::new(Field::new("s", DataType::Utf8, true))),
                ]
                .into_iter()
                .collect(),
                mode,
            );
            let outer_target = Field::new(
                "u",
                DataType::Union(
                    [(0, Arc::new(Field::new("inner", inner_union, true)))]
                        .into_iter()
                        .collect(),
                    mode,
                ),
                true,
            );
            assert!(can_cast_field_with_schema_evolution(
                &Field::new("n", DataType::Null, true),
                &outer_target,
                StructFieldMatching::Name,
                SchemaEvolutionCastMode::Strict,
            )?);
            let casted = cast_by_name(&null_source, &outer_target)?;
            assert_eq!(casted.len(), 2);
            assert_eq!(casted.logical_null_count(), 2);
            let inner = casted
                .as_any()
                .downcast_ref::<UnionArray>()
                .unwrap()
                .child(0)
                .as_any()
                .downcast_ref::<UnionArray>()
                .unwrap();
            assert!(inner.type_ids().iter().all(|&tid| tid == 1));
            validate_same_type_unchecked_nullability(&casted, outer_target.data_type(), "u", None)?;
        }

        // 3. Empty Union with len > 0 returns an error (never panics), both directly and masked
        // inside an all-null Struct; len == 0 succeeds.
        let empty_union_ty = DataType::Union(UnionFields::empty(), UnionMode::Sparse);
        let empty_union_field = Field::new("eu", empty_union_ty.clone(), true);
        assert!(cast_by_name(&null_source, &empty_union_field).is_err());
        let empty_null: ArrayRef = Arc::new(NullArray::new(0));
        let empty_casted = cast_by_name(&empty_null, &empty_union_field)?;
        assert_eq!(empty_casted.len(), 0);

        let masked_struct_source: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("u", DataType::Null, true)].into(),
            vec![Arc::new(NullArray::new(1))],
            Some(NullBuffer::from(vec![false])),
        )?);
        let masked_struct_target = Field::new(
            "st",
            DataType::Struct(vec![Field::new("u", empty_union_ty, true)].into()),
            true,
        );
        assert!(cast_by_name(&masked_struct_source, &masked_struct_target).is_err());

        // 4. REE(Int16, ...) with len > i16::MAX returns an error instead of panicking.
        let large_null: ArrayRef = Arc::new(NullArray::new(i16::MAX as usize + 1));
        let ree_i16_target = Field::new(
            "ree16",
            DataType::RunEndEncoded(
                Arc::new(Field::new("ends", DataType::Int16, false)),
                Arc::new(Field::new("vals", DataType::Int32, true)),
            ),
            true,
        );
        assert!(cast_by_name(&large_null, &ree_i16_target).is_err());
        Ok(())
    }

    #[test]
    fn same_type_non_nullable_dictionary_union_and_ree_enforce_logical_nullability() -> Result<()> {
        let dict_ty = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int32));
        let union_ty = DataType::Union(
            [(0, Arc::new(Field::new("i", DataType::Int32, true)))]
                .into_iter()
                .collect(),
            UnionMode::Sparse,
        );
        let ree_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        );

        let logical = Arc::new(Schema::new(vec![
            Field::new("d", dict_ty.clone(), false),
            Field::new("u", union_ty.clone(), false),
            Field::new("r", ree_ty.clone(), false),
            Field::new("p", DataType::Int32, false),
        ]));
        let physical = Arc::new(Schema::new(vec![
            Field::new("d", dict_ty, true),
            Field::new("u", union_ty.clone(), true),
            Field::new("r", ree_ty, true),
            Field::new("p", DataType::Int32, true),
        ]));
        assert!(schema_needs_same_type_nullability_check(logical.as_ref()));

        let adapter = create_schema_evolution_adapter(
            logical,
            physical.clone(),
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )?;
        let d_expr = adapter.rewrite(Arc::new(Column::new("d", 0)))?;
        let u_expr = adapter.rewrite(Arc::new(Column::new("u", 1)))?;
        let r_expr = adapter.rewrite(Arc::new(Column::new("r", 2)))?;
        let p_expr = adapter.rewrite(Arc::new(Column::new("p", 3)))?;
        assert!(
            d_expr
                .downcast_ref::<SchemaEvolutionCastColumnExpr>()
                .is_some()
        );
        assert!(
            u_expr
                .downcast_ref::<SchemaEvolutionCastColumnExpr>()
                .is_some()
        );
        assert!(
            r_expr
                .downcast_ref::<SchemaEvolutionCastColumnExpr>()
                .is_some()
        );
        assert!(p_expr.downcast_ref::<Column>().is_some());

        // Dictionary with non-null keys referencing a NULL slot in values (null_count == 0,
        // logical_null_count == 1).
        let dirty_dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(Int32Array::from(vec![Some(10), None])),
        )?);
        let DataType::Union(u_fields, _) = &union_ty else {
            unreachable!()
        };
        let dirty_union: ArrayRef = Arc::new(UnionArray::try_new(
            u_fields.clone(),
            ScalarBuffer::from(vec![0_i8, 0_i8]),
            None,
            vec![Arc::new(Int32Array::from(vec![Some(10), None]))],
        )?);
        let dirty_ree: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2]),
            &Int32Array::from(vec![Some(10), None]),
        )?);
        let batch = RecordBatch::try_new(
            physical.clone(),
            vec![
                dirty_dict,
                dirty_union,
                dirty_ree,
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        )?;

        assert!(d_expr.evaluate(&batch).is_err());
        assert!(u_expr.evaluate(&batch).is_err());
        assert!(r_expr.evaluate(&batch).is_err());

        // Clean batches with zero logical nulls succeed.
        let clean_dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0]),
            Arc::new(Int32Array::from(vec![Some(10), None])),
        )?);
        let clean_union: ArrayRef = Arc::new(UnionArray::try_new(
            u_fields.clone(),
            ScalarBuffer::from(vec![0_i8, 0_i8]),
            None,
            vec![Arc::new(Int32Array::from(vec![Some(10), Some(20)]))],
        )?);
        let clean_ree: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2]),
            &Int32Array::from(vec![Some(10), Some(20)]),
        )?);
        let clean_batch = RecordBatch::try_new(
            physical,
            vec![
                clean_dict,
                clean_union,
                clean_ree,
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        )?;
        assert_eq!(
            d_expr
                .evaluate(&clean_batch)?
                .into_array(2)?
                .logical_null_count(),
            0
        );
        assert_eq!(
            u_expr
                .evaluate(&clean_batch)?
                .into_array(2)?
                .logical_null_count(),
            0
        );
        assert_eq!(
            r_expr
                .evaluate(&clean_batch)?
                .into_array(2)?
                .logical_null_count(),
            0
        );
        Ok(())
    }

    #[test]
    fn dictionary_of_non_nullable_union_with_null_keys_casts_to_nullable_union() -> Result<()> {
        let source_union_fields: UnionFields = [
            (0, Arc::new(Field::new("i", DataType::Int32, false))),
            (1, Arc::new(Field::new("s", DataType::Utf8, false))),
        ]
        .into_iter()
        .collect();
        let source_union: ArrayRef = Arc::new(UnionArray::try_new(
            source_union_fields.clone(),
            ScalarBuffer::from(vec![0_i8]),
            None,
            vec![
                Arc::new(Int32Array::from(vec![42])),
                Arc::new(StringArray::from(vec!["unused"])),
            ],
        )?);
        let source_dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![None, Some(0)]),
            source_union,
        )?);

        let target_union_fields: UnionFields = [
            (0, Arc::new(Field::new("i", DataType::Int64, true))),
            (1, Arc::new(Field::new("s", DataType::Utf8, true))),
        ]
        .into_iter()
        .collect();
        let target_field = Field::new(
            "u",
            DataType::Union(target_union_fields, UnionMode::Sparse),
            true,
        );

        assert!(can_cast_field_with_schema_evolution(
            &Field::new("u", source_dict.data_type().clone(), true),
            &target_field,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )?);
        let casted = cast_by_name(&source_dict, &target_field)?;
        assert_eq!(casted.len(), 2);
        assert_eq!(casted.logical_null_count(), 1);
        let casted_union = casted.as_any().downcast_ref::<UnionArray>().unwrap();
        let i_child = casted_union.child(0).as_primitive::<Int64Type>();
        assert!(i_child.is_null(0));
        assert_eq!(i_child.value(1), 42);

        // Masked null key inside a nullable Struct targeting a non-nullable Union arm succeeds.
        let masked_struct: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("u", source_dict.data_type().clone(), true)].into(),
            vec![source_dict],
            Some(NullBuffer::from(vec![false, true])),
        )?);
        let strict_target_fields: UnionFields = [
            (0, Arc::new(Field::new("i", DataType::Int64, false))),
            (1, Arc::new(Field::new("s", DataType::Utf8, false))),
        ]
        .into_iter()
        .collect();
        let struct_target = Field::new(
            "st",
            DataType::Struct(
                vec![Field::new(
                    "u",
                    DataType::Union(strict_target_fields, UnionMode::Sparse),
                    true,
                )]
                .into(),
            ),
            true,
        );
        let casted_struct = cast_by_name(&masked_struct, &struct_target)?;
        assert_eq!(casted_struct.len(), 2);
        assert!(casted_struct.is_null(0));
        assert!(casted_struct.is_valid(1));
        Ok(())
    }

    #[test]
    fn non_dictionary_to_dictionary_respects_relaxed_timezone_cast_mode() -> Result<()> {
        let epoch_ticks = 1_700_000_000_000_000_i64;
        let source: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![Some(epoch_ticks)])
                .with_timezone("America/Los_Angeles"),
        );
        let target = Field::new(
            "ts",
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Timestamp(TimeUnit::Microsecond, None)),
            ),
            true,
        );
        let casted = cast_array_with_schema_evolution_relaxed_tz(
            &source,
            &target,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;
        let dict = casted.as_dictionary::<Int32Type>();
        let values = dict
            .values()
            .as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>();
        assert_eq!(values.value(dict.keys().value(0) as usize), epoch_ticks);
        Ok(())
    }

    #[test]
    fn list_view_slices_unreferenced_slots_and_preserves_overlapping_views() -> Result<()> {
        // 1. Sliced ListView with unreferenced slot "bad" casts cleanly to nullable ListView<Int64>.
        let values: ArrayRef = Arc::new(StringArray::from(vec!["bad", "42"]));
        let list_view = ListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            ScalarBuffer::from(vec![0_i32, 1_i32]),
            ScalarBuffer::from(vec![1_i32, 1_i32]),
            values,
            None,
        )?;
        let sliced: ArrayRef = Arc::new(list_view.slice(1, 1));
        let target = Field::new(
            "lv",
            DataType::ListView(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        );
        let casted = cast_by_name(&sliced, &target)?;
        let casted_lv = casted.as_any().downcast_ref::<ListViewArray>().unwrap();
        assert_eq!(casted_lv.len(), 1);
        assert_eq!(
            casted_lv.value(0).as_primitive::<Int64Type>().values(),
            &[42_i64]
        );

        // 2. Overlapping ListView preserves shared backing values without compacting or overflowing i32.
        let backing_len = 1_048_576usize;
        let rows = 2049usize; // 2049 * 1_048_576 = 2_148_532_224 > i32::MAX if naively compacted
        let backing: ArrayRef = Arc::new(Int32Array::from(vec![1_i32; backing_len]));
        let offsets = ScalarBuffer::from(vec![0_i32; rows]);
        let sizes = ScalarBuffer::from(vec![backing_len as i32; rows]);
        let (prepared_values, prepared_offsets, prepared_sizes) =
            prepare_list_view_values_and_offsets(&offsets, &sizes, &backing, None, true)?;
        assert_eq!(prepared_values.len(), backing_len);
        assert_eq!(prepared_offsets.len(), rows);
        assert_eq!(prepared_sizes.len(), rows);
        Ok(())
    }

    #[test]
    fn evaluate_zero_row_batch_with_null_scalar_succeeds_for_non_nullable_targets() -> Result<()> {
        let empty_schema = Arc::new(Schema::empty());
        let empty_batch = RecordBatch::new_empty(Arc::clone(&empty_schema));

        // Same-type Int32(None) -> Int32 NOT NULL on 0-row batch.
        let expr_1a = SchemaEvolutionCastColumnExpr::from_parts(
            Arc::new(Literal::new(ScalarValue::Int32(None))),
            Arc::new(Field::new("c", DataType::Int32, true)),
            Arc::new(Field::new("c", DataType::Int32, false)),
            None,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        );
        let out_1a = expr_1a
            .evaluate(&empty_batch)?
            .into_array(empty_batch.num_rows())?;
        assert_eq!(out_1a.len(), 0);
        assert_eq!(out_1a.data_type(), &DataType::Int32);
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)])),
            vec![out_1a],
        )?;

        // Cross-type Int32(None) -> Int64 NOT NULL on 0-row batch.
        let expr_1b = SchemaEvolutionCastColumnExpr::from_parts(
            Arc::new(Literal::new(ScalarValue::Int32(None))),
            Arc::new(Field::new("c", DataType::Int32, true)),
            Arc::new(Field::new("c", DataType::Int64, false)),
            None,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        );
        let out_1b = expr_1b
            .evaluate(&empty_batch)?
            .into_array(empty_batch.num_rows())?;
        assert_eq!(out_1b.len(), 0);
        assert_eq!(out_1b.data_type(), &DataType::Int64);
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("c", DataType::Int64, false)])),
            vec![out_1b],
        )?;

        // Same-type Struct(None) -> Struct<a: Int32 NOT NULL> NOT NULL on 0-row batch.
        let struct_fields: Fields = vec![Field::new("a", DataType::Int32, false)].into();
        let struct_scalar =
            ScalarValue::Struct(Arc::new(StructArray::new_null(struct_fields.clone(), 1)));
        let expr_1c = SchemaEvolutionCastColumnExpr::from_parts(
            Arc::new(Literal::new(struct_scalar)),
            Arc::new(Field::new(
                "s",
                DataType::Struct(struct_fields.clone()),
                true,
            )),
            Arc::new(Field::new(
                "s",
                DataType::Struct(struct_fields.clone()),
                false,
            )),
            None,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        );
        let out_1c = expr_1c
            .evaluate(&empty_batch)?
            .into_array(empty_batch.num_rows())?;
        assert_eq!(out_1c.len(), 0);
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                DataType::Struct(struct_fields),
                false,
            )])),
            vec![out_1c],
        )?;

        // Also RunEndEncoded(values NOT NULL) preserves exact target DataType on 0-row batch.
        let ree_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int32, false)),
        );
        let expr_ree = SchemaEvolutionCastColumnExpr::from_parts(
            Arc::new(Literal::new(ScalarValue::Int32(None))),
            Arc::new(Field::new("r", DataType::Int32, true)),
            Arc::new(Field::new("r", ree_ty.clone(), false)),
            None,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        );
        let out_ree = expr_ree
            .evaluate(&empty_batch)?
            .into_array(empty_batch.num_rows())?;
        assert_eq!(out_ree.len(), 0);
        assert_eq!(out_ree.data_type(), &ree_ty);
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("r", ree_ty, false)])),
            vec![out_ree],
        )?;

        // Non-empty batch still rejects null scalar for non-nullable target.
        let one_row_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )?;
        assert!(expr_1a.evaluate(&one_row_batch).is_err());
        assert!(expr_1b.evaluate(&one_row_batch).is_err());
        Ok(())
    }

    #[test]
    fn non_ree_to_ree_preserves_non_nullable_values_type_and_rejects_dict_null_keys() -> Result<()>
    {
        let ree_nn_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("ends", DataType::Int32, false)),
            Arc::new(Field::new("vals", DataType::Int32, false)),
        );

        // Int32 (nullable, 0 nulls) -> REE(values NOT NULL) via adapter + RecordBatch::try_new.
        let physical_schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Int32, true)]));
        let logical_schema = Arc::new(Schema::new(vec![Field::new("r", ree_nn_ty.clone(), false)]));
        let adapter = SchemaEvolutionPhysicalExprAdapterFactory {}
            .create(Arc::clone(&logical_schema), Arc::clone(&physical_schema))?;
        let rewritten = adapter.rewrite(Arc::new(Column::new("r", 0)))?;
        let batch = RecordBatch::try_new(
            physical_schema,
            vec![Arc::new(Int32Array::from(vec![
                Some(10),
                Some(10),
                Some(20),
            ]))],
        )?;
        let out = rewritten.evaluate(&batch)?.into_array(batch.num_rows())?;
        assert_eq!(out.data_type(), &ree_nn_ty);
        assert_eq!(out.logical_null_count(), 0);
        RecordBatch::try_new(logical_schema, vec![out])?;

        // Dictionary(Int32, Int32) with unmasked null key -> nullable REE(values NOT NULL) fails.
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None]),
            Arc::new(Int32Array::from(vec![10])),
        )?);
        let ree_nullable_target = Field::new("r", ree_nn_ty.clone(), true);
        assert!(cast_by_name(&dict, &ree_nullable_target).is_err());

        // Struct<r: Int32 nullable> with parent-masked null -> Struct<r: REE(values NOT NULL) NOT NULL>.
        let masked_struct: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("r", DataType::Int32, true)].into(),
            vec![Arc::new(Int32Array::from(vec![Some(10), None]))],
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let struct_target = Field::new(
            "s",
            DataType::Struct(vec![Field::new("r", ree_nn_ty.clone(), false)].into()),
            true,
        );
        let casted_struct = cast_by_name(&masked_struct, &struct_target)?;
        assert_eq!(casted_struct.data_type(), struct_target.data_type());
        assert!(casted_struct.is_valid(0));
        assert!(casted_struct.is_null(1));

        // Unmasked null inside valid struct row fails cleanly.
        let unmasked_struct: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("r", DataType::Int32, true)].into(),
            vec![Arc::new(Int32Array::from(vec![Some(10), None]))],
            None,
        )?);
        assert!(cast_by_name(&unmasked_struct, &struct_target).is_err());
        Ok(())
    }

    #[test]
    fn same_type_nullability_validation_covers_nested_containers_and_project_parquet_path()
    -> Result<()> {
        // Normal Parquet types still skip same-type nullability checks (zero overhead).
        let normal_parquet_field = Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("a", DataType::Int32, false),
                    Field::new(
                        "l",
                        DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
                        false,
                    ),
                    Field::new(
                        "m",
                        DataType::Map(
                            Arc::new(Field::new(
                                "entries",
                                DataType::Struct(
                                    vec![
                                        Field::new("key", DataType::Utf8, false),
                                        Field::new("value", DataType::Int32, false),
                                    ]
                                    .into(),
                                ),
                                false,
                            )),
                            false,
                        ),
                        false,
                    ),
                ]
                .into(),
            ),
            false,
        );
        assert!(!field_needs_same_type_nullability_check(
            &normal_parquet_field
        ));

        let dict_ty = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int32));
        let dirty_dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(Int32Array::from(vec![Some(1), None])),
        )?);

        // IPC List<Dict NOT NULL> with value null (accepted by ArrayData::validate_nulls & IPC StreamReader).
        let list_dict_field = Field::new(
            "l",
            DataType::List(Arc::new(Field::new("item", dict_ty.clone(), false))),
            true,
        );
        assert!(field_needs_same_type_nullability_check(&list_dict_field));
        let raw_list_dict_data = ArrayData::builder(list_dict_field.data_type().clone())
            .len(1)
            .add_buffer(
                OffsetBuffer::<i32>::from_lengths([2])
                    .into_inner()
                    .into_inner(),
            )
            .add_child_data(dirty_dict.to_data())
            .build()?;
        let list_dict_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![list_dict_field.clone()])),
            vec![make_array(raw_list_dict_data)],
        )?;
        let mut ipc_buf = Vec::new();
        {
            let mut w = StreamWriter::try_new(&mut ipc_buf, &list_dict_batch.schema())?;
            w.write(&list_dict_batch)?;
            w.finish()?;
        }
        let roundtripped = StreamReader::try_new(Cursor::new(ipc_buf), None)?
            .next()
            .unwrap()?;
        assert!(cast_by_name(roundtripped.column(0), &list_dict_field).is_err());

        // IPC ListView<Int32 NOT NULL> with null element (unchecked by Arrow IPC).
        let lv_nn_field = Field::new(
            "lv",
            DataType::ListView(Arc::new(Field::new("item", DataType::Int32, false))),
            true,
        );
        assert!(field_needs_same_type_nullability_check(&lv_nn_field));
        let raw_lv_data = ArrayData::builder(lv_nn_field.data_type().clone())
            .len(1)
            .add_buffer(ScalarBuffer::from(vec![0_i32]).into_inner())
            .add_buffer(ScalarBuffer::from(vec![2_i32]).into_inner())
            .add_child_data(Int32Array::from(vec![Some(1), None]).to_data())
            .build()?;
        let lv_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![lv_nn_field.clone()])),
            vec![make_array(raw_lv_data)],
        )?;
        let mut lv_ipc_buf = Vec::new();
        {
            let mut w = StreamWriter::try_new(&mut lv_ipc_buf, &lv_batch.schema())?;
            w.write(&lv_batch)?;
            w.finish()?;
        }
        let lv_roundtripped = StreamReader::try_new(Cursor::new(lv_ipc_buf), None)?
            .next()
            .unwrap()?;
        assert!(cast_by_name(lv_roundtripped.column(0), &lv_nn_field).is_err());

        // Struct<d: Dict(Union(0: Int32 nullable, 1: Int32 NOT NULL)) NOT NULL> with logical null in arm 0.
        let union_fields: UnionFields = [
            (0, Arc::new(Field::new("a", DataType::Int32, true))),
            (1, Arc::new(Field::new("b", DataType::Int32, false))),
        ]
        .into_iter()
        .collect();
        let union_vals: ArrayRef = Arc::new(UnionArray::try_new(
            union_fields.clone(),
            vec![0_i8].into(),
            Some(vec![0_i32].into()),
            vec![
                Arc::new(Int32Array::from(vec![None])),
                Arc::new(Int32Array::from(Vec::<i32>::new())),
            ],
        )?);
        let dict_union: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0]),
            union_vals,
        )?);
        let struct_dict_union_field = Field::new(
            "s",
            DataType::Struct(vec![Field::new("d", dict_union.data_type().clone(), false)].into()),
            true,
        );
        assert!(field_needs_same_type_nullability_check(
            &struct_dict_union_field
        ));
        let struct_dict_union = make_array(
            ArrayData::builder(struct_dict_union_field.data_type().clone())
                .len(1)
                .add_child_data(dict_union.to_data())
                .build()?,
        );
        assert!(cast_by_name(&struct_dict_union, &struct_dict_union_field).is_err());

        // Nested Struct<Dict NN>, FixedSizeList<Dict NN>, Map<Dict NN key>, Struct<Union NN>, Struct<REE NN>.
        let struct_dict_field = Field::new(
            "s",
            DataType::Struct(vec![Field::new("d", dict_ty.clone(), false)].into()),
            true,
        );
        assert!(field_needs_same_type_nullability_check(&struct_dict_field));
        let struct_dict = make_array(
            ArrayData::builder(struct_dict_field.data_type().clone())
                .len(2)
                .add_child_data(dirty_dict.to_data())
                .build()?,
        );
        assert!(cast_by_name(&struct_dict, &struct_dict_field).is_err());

        let fsl_dict_field = Field::new(
            "fsl",
            DataType::FixedSizeList(Arc::new(Field::new("item", dict_ty.clone(), false)), 2),
            true,
        );
        assert!(field_needs_same_type_nullability_check(&fsl_dict_field));
        let fsl_dict = make_array(
            ArrayData::builder(fsl_dict_field.data_type().clone())
                .len(1)
                .add_child_data(dirty_dict.to_data())
                .build()?,
        );
        assert!(cast_by_name(&fsl_dict, &fsl_dict_field).is_err());

        let map_entries_fields: Fields = vec![
            Field::new("key", dict_ty.clone(), false),
            Field::new("value", DataType::Int32, true),
        ]
        .into();
        let map_entries_field = Arc::new(Field::new(
            "entries",
            DataType::Struct(map_entries_fields.clone()),
            false,
        ));
        let map_dict_field = Field::new(
            "m",
            DataType::Map(Arc::clone(&map_entries_field), false),
            true,
        );
        assert!(field_needs_same_type_nullability_check(&map_dict_field));
        let map_entries_data = ArrayData::builder(DataType::Struct(map_entries_fields))
            .len(2)
            .add_child_data(dirty_dict.to_data())
            .add_child_data(Int32Array::from(vec![10, 20]).to_data())
            .build()?;
        let map_dict = make_array(
            ArrayData::builder(map_dict_field.data_type().clone())
                .len(1)
                .add_buffer(
                    OffsetBuffer::<i32>::from_lengths([2])
                        .into_inner()
                        .into_inner(),
                )
                .add_child_data(map_entries_data)
                .build()?,
        );
        assert!(cast_by_name(&map_dict, &map_dict_field).is_err());

        // Struct<u: Union(0: Int32 nullable) NOT NULL> with null in arm 0.
        let nullable_union_fields: UnionFields =
            [(0, Arc::new(Field::new("a", DataType::Int32, true)))]
                .into_iter()
                .collect();
        let union_with_null: ArrayRef = Arc::new(UnionArray::try_new(
            nullable_union_fields.clone(),
            vec![0_i8].into(),
            None,
            vec![Arc::new(Int32Array::from(vec![None]))],
        )?);
        let struct_union_field = Field::new(
            "s",
            DataType::Struct(
                vec![Field::new(
                    "u",
                    DataType::Union(nullable_union_fields, UnionMode::Sparse),
                    false,
                )]
                .into(),
            ),
            true,
        );
        assert!(field_needs_same_type_nullability_check(&struct_union_field));
        let struct_union = make_array(
            ArrayData::builder(struct_union_field.data_type().clone())
                .len(1)
                .add_child_data(union_with_null.to_data())
                .build()?,
        );
        assert!(cast_by_name(&struct_union, &struct_union_field).is_err());

        // Struct<r: REE(values nullable) NOT NULL> with null value.
        let ree_nullable_vals: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1]),
            &Int32Array::from(vec![None]),
        )?);
        let struct_ree_field = Field::new(
            "s",
            DataType::Struct(
                vec![Field::new(
                    "r",
                    ree_nullable_vals.data_type().clone(),
                    false,
                )]
                .into(),
            ),
            true,
        );
        assert!(field_needs_same_type_nullability_check(&struct_ree_field));
        let struct_ree = make_array(
            ArrayData::builder(struct_ree_field.data_type().clone())
                .len(1)
                .add_child_data(ree_nullable_vals.to_data())
                .build()?,
        );
        assert!(cast_by_name(&struct_ree, &struct_ree_field).is_err());

        // project_parquet_path get_field(s, 'u') where u is Union(0: Int32 NOT NULL) with null.
        let nn_union_fields: UnionFields = [(0, Arc::new(Field::new("a", DataType::Int32, false)))]
            .into_iter()
            .collect();
        let nn_union_ty = DataType::Union(nn_union_fields.clone(), UnionMode::Sparse);
        let nn_union_with_null: ArrayRef = Arc::new(UnionArray::try_new(
            nn_union_fields,
            vec![0_i8].into(),
            None,
            vec![Arc::new(Int32Array::from(vec![None]))],
        )?);
        let s_fields: Fields = vec![Field::new("u", nn_union_ty, true)].into();
        let s_schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(s_fields.clone()),
            true,
        )]));
        let parquet_adapter =
            SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::with_cast_mode(
                StructFieldMatching::Name,
                SchemaEvolutionCastMode::Parquet,
            )
            .create(Arc::clone(&s_schema), Arc::clone(&s_schema))?;
        let get_field_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(datafusion::functions::core::get_field().as_ref().clone()),
            vec![
                Arc::new(Column::new("s", 0)),
                Arc::new(Literal::new(ScalarValue::Utf8(Some("u".to_string())))),
            ],
            s_schema.as_ref(),
            Arc::new(datafusion::config::ConfigOptions::default()),
        )?);
        let rewritten = parquet_adapter.rewrite(get_field_expr)?;
        assert!(
            rewritten
                .downcast_ref::<SchemaEvolutionCastColumnExpr>()
                .is_some(),
            "expected project_parquet_path to wrap Union(NN) in SchemaEvolutionCastColumnExpr"
        );
        let s_batch = RecordBatch::try_new(
            s_schema,
            vec![Arc::new(StructArray::try_new(
                s_fields,
                vec![nn_union_with_null],
                None,
            )?)],
        )?;
        assert!(rewritten.evaluate(&s_batch).is_err());
        Ok(())
    }

    #[test]
    fn cross_container_list_view_and_run_end_encoded_casts_preserve_parent_nulls() -> Result<()> {
        // 1. Out-of-order ListView(nullable, with null row pointing to [null]) -> List<Int64 NOT NULL>.
        let lv: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![2_i32, 0, 1]),
            ScalarBuffer::from(vec![2_i32, 1, 1]),
            Arc::new(Int32Array::from(vec![Some(10), None, Some(30), Some(40)])),
            Some(NullBuffer::from(vec![true, true, false])),
        )?);
        let target_list = Field::new(
            "l",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            true,
        );
        assert!(can_cast_field_with_schema_evolution(
            &Field::new("l", lv.data_type().clone(), true),
            &target_list,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )?);
        let casted_list = cast_by_name(&lv, &target_list)?;
        let list_arr = casted_list.as_list::<i32>();
        assert_eq!(list_arr.len(), 3);
        assert_eq!(
            list_arr
                .value(0)
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[30, 40]
        );
        assert_eq!(
            list_arr
                .value(1)
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[10]
        );
        assert!(list_arr.is_null(2));

        // 2. LargeListView(null row [null]) -> ListView<Int32 NOT NULL>.
        let llv: ArrayRef = Arc::new(LargeListViewArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            ScalarBuffer::from(vec![0_i64, 1]),
            ScalarBuffer::from(vec![1_i64, 1]),
            Arc::new(Int32Array::from(vec![Some(5), None])),
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let target_lv_nn = Field::new(
            "lv",
            DataType::ListView(Arc::new(Field::new("item", DataType::Int32, false))),
            true,
        );
        let casted_lv = cast_by_name(&llv, &target_lv_nn)?;
        let lv_out = casted_lv.as_any().downcast_ref::<ListViewArray>().unwrap();
        assert_eq!(lv_out.len(), 2);
        assert_eq!(
            lv_out
                .value(0)
                .as_primitive::<Int32Type>()
                .values()
                .as_ref(),
            &[5]
        );
        assert!(lv_out.is_null(1));

        // 3. Struct<arr: List> with parent-masked [null] -> Struct<arr: ListView<Int32 NOT NULL>>.
        let inner_list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, true)),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::new(Int32Array::from(vec![Some(7), None])),
            None,
        )?);
        let masked_struct: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("arr", inner_list.data_type().clone(), true)].into(),
            vec![inner_list],
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let target_struct_lv = Field::new(
            "s",
            DataType::Struct(
                vec![Field::new(
                    "arr",
                    DataType::ListView(Arc::new(Field::new("item", DataType::Int32, false))),
                    true,
                )]
                .into(),
            ),
            true,
        );
        let casted_struct_lv = cast_by_name(&masked_struct, &target_struct_lv)?;
        assert!(casted_struct_lv.is_valid(0));
        assert!(casted_struct_lv.is_null(1));
        let inner_lv = casted_struct_lv
            .as_struct()
            .column(0)
            .as_any()
            .downcast_ref::<ListViewArray>()
            .unwrap();
        assert_eq!(
            inner_lv
                .value(0)
                .as_primitive::<Int32Type>()
                .values()
                .as_ref(),
            &[7]
        );

        // 4. RunEndEncoded(Int32, Struct<a: Int32>) -> Struct<a: Int64 NOT NULL> (sliced + parent-masked).
        let ree_vals = StructArray::try_new(
            vec![Field::new("a", DataType::Int32, true)].into(),
            vec![Arc::new(Int32Array::from(vec![Some(1), Some(2), None]))],
            None,
        )?;
        let ree_full: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 4, 5]),
            &ree_vals,
        )?);
        let ree_sliced = ree_full.slice(1, 3); // values: [1, 2, 2]
        let target_struct_nn = Field::new(
            "s",
            DataType::Struct(vec![Field::new("a", DataType::Int64, false)].into()),
            false,
        );
        let casted_ree = cast_by_name(&ree_sliced, &target_struct_nn)?;
        assert_eq!(casted_ree.len(), 3);
        assert_eq!(
            casted_ree
                .as_struct()
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[1_i64, 2, 2]
        );

        // Empty sliced REE at non-zero offset -> Struct<a: Int64 NOT NULL>.
        let ree_empty = ree_full.slice(2, 0);
        let casted_empty = cast_by_name(&ree_empty, &target_struct_nn)?;
        assert_eq!(casted_empty.len(), 0);
        assert_eq!(casted_empty.data_type(), target_struct_nn.data_type());

        // Parent-masked null run inside outer Struct succeeds; unmasked null run fails.
        let outer_ree_struct: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("inner", ree_full.data_type().clone(), true)].into(),
            vec![Arc::clone(&ree_full)],
            Some(NullBuffer::from(vec![true, true, true, true, false])),
        )?);
        let outer_target = Field::new(
            "outer",
            DataType::Struct(
                vec![Field::new(
                    "inner",
                    DataType::Struct(vec![Field::new("a", DataType::Int64, false)].into()),
                    true,
                )]
                .into(),
            ),
            true,
        );
        let casted_outer = cast_by_name(&outer_ree_struct, &outer_target)?;
        assert_eq!(casted_outer.len(), 5);
        assert!(casted_outer.is_null(4));

        // Unmasked null run fails cleanly.
        assert!(cast_by_name(&ree_full, &target_struct_nn).is_err());
        Ok(())
    }

    #[test]
    fn dictionary_and_run_end_encoded_dispatch_boundary_and_overflow() -> Result<()> {
        use datafusion::physical_expr_adapter::BatchAdapterFactory;

        let ree_i16_i32_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        );
        let ree_i16_i64_nn_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int64, false)),
        );
        let ree_i16_utf8_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Utf8, true)),
        );

        // Dictionary(Int32, Int32) len 32_767 -> REE(Int16, Int32): Ok with exact values.
        let dict_32767: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 32_767]),
            Arc::new(Int32Array::from(vec![42])),
        )?);
        let target_i16_i32 = Field::new("r", ree_i16_i32_ty.clone(), true);
        let casted_32767 = cast_by_name(&dict_32767, &target_i16_i32)?;
        assert_eq!(casted_32767.len(), 32_767);
        assert_eq!(casted_32767.data_type(), &ree_i16_i32_ty);
        let run_32767 = casted_32767.as_run::<Int16Type>();
        assert_eq!(run_32767.run_ends().values(), &[32_767_i16]);
        assert_eq!(
            run_32767
                .values()
                .as_primitive::<Int32Type>()
                .values()
                .as_ref(),
            &[42]
        );

        // Dictionary(Int32, Int32) len 32_768 & 40_000 (1 run and alternating) -> REE(Int16, *): clean Err.
        let target_i16_i64_nn = Field::new("r", ree_i16_i64_nn_ty, false);
        for (len, alternating) in [(32_768, false), (40_000, false), (40_000, true)] {
            let keys: Vec<i32> = if alternating {
                (0..len).map(|i| (i % 2) as i32).collect()
            } else {
                vec![0; len]
            };
            let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys),
                Arc::new(Int32Array::from(vec![10, 20])),
            )?);
            let err1 = cast_by_name(&dict, &target_i16_i32).unwrap_err();
            assert!(
                err1.to_string().contains("Run end index out of range"),
                "unexpected error for len={len}: {err1}"
            );
            let err2 = cast_by_name(&dict, &target_i16_i64_nn).unwrap_err();
            assert!(
                err2.to_string().contains("Run end index out of range"),
                "unexpected error for len={len}: {err2}"
            );
        }

        // Dictionary(Int32, Utf8) len 40_000 -> REE(Int16, Utf8): clean Err.
        let dict_utf8_40k: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 40_000]),
            Arc::new(StringArray::from(vec!["hello"])),
        )?);
        let err =
            cast_by_name(&dict_utf8_40k, &Field::new("r", ree_i16_utf8_ty, true)).unwrap_err();
        assert!(err.to_string().contains("Run end index out of range"));

        // Dictionary(Int32, REE(Int16, Int32)) -> REE(Int16, Int32/Int64): len 32_768 Err, len 10 Ok.
        let inner_ree: ArrayRef = Arc::new(RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![1, 2]),
            &Int32Array::from(vec![7, 9]),
        )?);
        let dict_ree_32768: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 32_768]),
            Arc::clone(&inner_ree),
        )?);
        assert!(
            cast_by_name(&dict_ree_32768, &target_i16_i32)
                .unwrap_err()
                .to_string()
                .contains("Run end index out of range")
        );
        let dict_ree_10: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0, 1, 1, 1, 0, 0, 0, 1, 1]),
            inner_ree,
        )?);
        let casted_dict_ree = cast_by_name(&dict_ree_10, &target_i16_i64_nn)?;
        assert_eq!(casted_dict_ree.len(), 10);
        let run_out = casted_dict_ree.as_run::<Int16Type>();
        assert_eq!(run_out.run_ends().values(), &[2, 5, 8, 10]);
        assert_eq!(
            run_out
                .values()
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[7_i64, 9, 7, 9]
        );

        // Struct<r: Dict(Int32, Int32)> with masked null rows -> Struct<r: REE(Int16, Int32 NOT NULL)>.
        let ree_i16_i32_nn_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int32, false)),
        );
        let target_struct_ree_nn = Field::new(
            "s",
            DataType::Struct(vec![Field::new("r", ree_i16_i32_nn_ty, false)].into()),
            true,
        );
        let make_masked_dict_struct = |masked_count: usize| -> Result<ArrayRef> {
            let mut keys = Vec::with_capacity(1 + masked_count);
            let mut validity = Vec::with_capacity(1 + masked_count);
            keys.push(Some(0));
            validity.push(true);
            keys.resize(1 + masked_count, None);
            validity.resize(1 + masked_count, false);
            let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys),
                Arc::new(Int32Array::from(vec![99])),
            )?);
            Ok(Arc::new(StructArray::try_new(
                vec![Field::new("r", dict.data_type().clone(), true)].into(),
                vec![dict],
                Some(NullBuffer::from(validity)),
            )?))
        };
        assert!(
            cast_by_name(&make_masked_dict_struct(32_767)?, &target_struct_ree_nn)
                .unwrap_err()
                .to_string()
                .contains("Run end index out of range")
        );
        let ok_masked = cast_by_name(&make_masked_dict_struct(5)?, &target_struct_ree_nn)?;
        assert_eq!(ok_masked.len(), 6);
        assert!(ok_masked.is_valid(0));
        assert!(ok_masked.is_null(1));

        // Dict(Int32, Int32) empty values + all-null keys -> REE(Int16, Int32 NULL): len 2 Ok, len 32_768 Err.
        let dict_empty_2: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![None, None]),
            Arc::new(Int32Array::from(Vec::<i32>::new())),
        )?);
        let out_empty_2 = cast_by_name(&dict_empty_2, &target_i16_i32)?;
        assert_eq!(out_empty_2.len(), 2);
        assert_eq!(out_empty_2.logical_null_count(), 2);
        let dict_empty_32768: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![None; 32_768]),
            Arc::new(Int32Array::from(Vec::<i32>::new())),
        )?);
        assert!(
            cast_by_name(&dict_empty_32768, &target_i16_i32)
                .unwrap_err()
                .to_string()
                .contains("Run end index out of range")
        );

        // Dict(Int32, Timestamp(ms, None)) -> REE(Int16, Timestamp(us, Some("UTC"))) under RelaxedTimezone.
        let dict_ts: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0, 1]),
            Arc::new(TimestampMillisecondArray::from(vec![1_000, 2_000])),
        )?);
        let target_ree_ts = Field::new(
            "ts",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int16, false)),
                Arc::new(Field::new(
                    "values",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    true,
                )),
            ),
            true,
        );
        let casted_ts = cast_array_with_schema_evolution_relaxed_tz(
            &dict_ts,
            &target_ree_ts,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::Name,
        )?;
        assert_eq!(casted_ts.len(), 3);
        let ts_run = casted_ts.as_run::<Int16Type>();
        assert_eq!(ts_run.run_ends().values(), &[2, 3]);
        assert_eq!(
            ts_run
                .values()
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .values()
                .as_ref(),
            &[1_000_000, 2_000_000]
        );

        // REE(Int32, Int32) len 40_000 -> REE(Int16, Int32) with safe: true returns clean Err.
        let ree_i32_40k: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![40_000]),
            &Int32Array::from(vec![5]),
        )?);
        let safe_opts = CastOptions {
            safe: true,
            ..Default::default()
        };
        let err_safe_ree = cast_array_with_schema_evolution(
            &ree_i32_40k,
            &target_i16_i32,
            &safe_opts,
            StructFieldMatching::Name,
        )
        .unwrap_err();
        assert!(
            err_safe_ree
                .to_string()
                .contains("Run end index out of range")
        );

        // Dict(Int32, Int32) with key 200 -> Dict(Int8, Int64) with safe: true returns clean Err.
        let vals_201: Vec<i32> = (0..201).collect();
        let dict_key_200: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 200]),
            Arc::new(Int32Array::from(vals_201)),
        )?);
        let target_dict_i8 = Field::new(
            "d",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
            true,
        );
        let err_dict_overflow = cast_array_with_schema_evolution(
            &dict_key_200,
            &target_dict_i8,
            &safe_opts,
            StructFieldMatching::Name,
        )
        .unwrap_err();
        assert!(
            err_dict_overflow
                .to_string()
                .contains("Could not convert 1 dictionary indexes"),
            "unexpected error: {err_dict_overflow}"
        );

        // REE(Int32, Int32) -> Dictionary(Int32, Int64): full, sliced, and empty.
        let ree_src: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 5]),
            &Int32Array::from(vec![10, 20]),
        )?);
        let target_dict_i32 = Field::new(
            "d",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64)),
            true,
        );
        assert!(can_cast_field_with_schema_evolution(
            &Field::new("d", ree_src.data_type().clone(), true),
            &target_dict_i32,
            StructFieldMatching::Name,
            SchemaEvolutionCastMode::Strict,
        )?);
        let casted_ree_dict = cast_by_name(&ree_src.slice(1, 3), &target_dict_i32)?;
        assert_eq!(casted_ree_dict.len(), 3);
        let unpacked =
            cast_with_options(&casted_ree_dict, &DataType::Int64, &DEFAULT_CAST_OPTIONS)?;
        assert_eq!(
            unpacked.as_primitive::<Int64Type>().values().as_ref(),
            &[10_i64, 20, 20]
        );
        let empty_ree_dict = cast_by_name(&ree_src.slice(2, 0), &target_dict_i32)?;
        assert_eq!(empty_ree_dict.len(), 0);
        assert_eq!(empty_ree_dict.data_type(), target_dict_i32.data_type());

        // BatchAdapterFactory + SchemaEvolutionPhysicalExprAdapterFactory path (Arrow/Avro).
        let dict_32768: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 32_768]),
            Arc::new(Int32Array::from(vec![1])),
        )?);
        let physical_schema = Arc::new(Schema::new(vec![Field::new(
            "r",
            dict_32768.data_type().clone(),
            true,
        )]));
        let logical_schema = Arc::new(Schema::new(vec![target_i16_i32]));
        let batch_adapter = BatchAdapterFactory::new(logical_schema)
            .with_adapter_factory(Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {}))
            .make_adapter(&physical_schema)?;
        let batch = RecordBatch::try_new(physical_schema, vec![dict_32768])?;
        let batch_err = batch_adapter.adapt_batch(&batch).unwrap_err();
        assert!(
            batch_err.to_string().contains("Run end index out of range"),
            "unexpected BatchAdapter error: {batch_err}"
        );
        Ok(())
    }

    #[test]
    fn take_for_schema_evolution_guards_nested_ree_fsl_union_and_defaults() -> Result<()> {
        let ree_i16_i32_vals: ArrayRef = Arc::new(RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![1]),
            &Int32Array::from(vec![7]),
        )?);
        let ree_i16_i64_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int64, true)),
        );

        // 1. Dict(Int32, Struct<r: REE(Int16, Int32)>) len 32_768 -> Struct<r: REE(Int16, Int64)>: clean Err.
        let struct_ree_val: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("r", ree_i16_i32_vals.data_type().clone(), true)].into(),
            vec![Arc::clone(&ree_i16_i32_vals)],
            None,
        )?);
        let dict_struct_ree: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 32_768]),
            Arc::clone(&struct_ree_val),
        )?);
        let target_struct_ree = Field::new(
            "s",
            DataType::Struct(vec![Field::new("r", ree_i16_i64_ty.clone(), true)].into()),
            true,
        );
        let err = cast_by_name(&dict_struct_ree, &target_struct_ree).unwrap_err();
        assert!(err.to_string().contains("Run end index out of range"));

        // 2. REE(Int32, Struct<r: REE(Int16, Int32)>) len 32_768 -> Struct<r: REE(Int16, Int64)>: clean Err.
        let ree_struct_ree: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![32_768]),
            &struct_ree_val,
        )?);
        let err = cast_by_name(&ree_struct_ree, &target_struct_ree).unwrap_err();
        assert!(err.to_string().contains("Run end index out of range"));

        // 3. Dict(Int32, FixedSizeList<REE(Int16, Int32), 2>) -> FixedSizeList<REE(Int16, Int64), 2>:
        //    len 16_384 (child len 32_768) Err; len 16_383 (child len 32_766) Ok.
        let ree_len2: ArrayRef = Arc::new(RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![2]),
            &Int32Array::from(vec![5]),
        )?);
        let fsl_ree_val: ArrayRef = Arc::new(FixedSizeListArray::try_new(
            Arc::new(Field::new("item", ree_len2.data_type().clone(), true)),
            2,
            ree_len2,
            None,
        )?);
        let target_fsl_ree = Field::new(
            "f",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", ree_i16_i64_ty.clone(), true)),
                2,
            ),
            true,
        );
        let dict_fsl_overflow: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 16_384]),
            Arc::clone(&fsl_ree_val),
        )?);
        assert!(
            cast_by_name(&dict_fsl_overflow, &target_fsl_ree)
                .unwrap_err()
                .to_string()
                .contains("Run end index out of range")
        );
        let dict_fsl_ok: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 16_383]),
            fsl_ree_val,
        )?);
        let out_fsl = cast_by_name(&dict_fsl_ok, &target_fsl_ree)?;
        assert_eq!(out_fsl.len(), 16_383);

        // 4. Dict(Int32, Union(Sparse, 0: REE(Int16, Int32))) len 32_768 -> Union(Sparse, 0: REE(Int16, Int64)): Err.
        let sparse_src_fields: UnionFields = [(
            0,
            Arc::new(Field::new("r", ree_i16_i32_vals.data_type().clone(), true)),
        )]
        .into_iter()
        .collect();
        let sparse_union_val: ArrayRef = Arc::new(UnionArray::try_new(
            sparse_src_fields,
            vec![0_i8].into(),
            None,
            vec![Arc::clone(&ree_i16_i32_vals)],
        )?);
        let dict_sparse_union: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 32_768]),
            sparse_union_val,
        )?);
        let target_sparse_union = Field::new(
            "u",
            DataType::Union(
                [(0, Arc::new(Field::new("r", ree_i16_i64_ty.clone(), true)))]
                    .into_iter()
                    .collect(),
                UnionMode::Sparse,
            ),
            true,
        );
        assert!(
            cast_by_name(&dict_sparse_union, &target_sparse_union)
                .unwrap_err()
                .to_string()
                .contains("Run end index out of range")
        );

        // 5. Dict(Int32, Union(Dense, 0: REE(Int16, Int32), 1: Int32)) len 40_000:
        //    all arm 0 -> clean Err; 10 arm 0 + 39_990 arm 1 -> Ok (zero false positives).
        let dense_src_fields: UnionFields = [
            (
                0,
                Arc::new(Field::new("r", ree_i16_i32_vals.data_type().clone(), true)),
            ),
            (1, Arc::new(Field::new("i", DataType::Int32, true))),
        ]
        .into_iter()
        .collect();
        let dense_union_val: ArrayRef = Arc::new(UnionArray::try_new(
            dense_src_fields,
            vec![0_i8, 1_i8].into(),
            Some(vec![0_i32, 0_i32].into()),
            vec![
                Arc::clone(&ree_i16_i32_vals),
                Arc::new(Int32Array::from(vec![123])),
            ],
        )?);
        let target_dense_union = Field::new(
            "u",
            DataType::Union(
                [
                    (0, Arc::new(Field::new("r", ree_i16_i64_ty, true))),
                    (1, Arc::new(Field::new("i", DataType::Int64, true))),
                ]
                .into_iter()
                .collect(),
                UnionMode::Dense,
            ),
            true,
        );
        let dict_dense_overflow: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 40_000]),
            Arc::clone(&dense_union_val),
        )?);
        assert!(
            cast_by_name(&dict_dense_overflow, &target_dense_union)
                .unwrap_err()
                .to_string()
                .contains("Run end index out of range")
        );
        let mut mixed_keys = vec![0_i32; 10];
        mixed_keys.resize(40_000, 1_i32);
        let dict_dense_ok: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(mixed_keys),
            dense_union_val,
        )?);
        let out_dense = cast_by_name(&dict_dense_ok, &target_dense_union)?;
        assert_eq!(out_dense.len(), 40_000);
        let out_dense_union = out_dense.as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(out_dense_union.child(0).len(), 10);
        assert_eq!(out_dense_union.child(1).len(), 39_990);

        // 6. Dict(Int32, Struct<r: REE(Int32, Int32 NOT NULL)>) with empty values + all-null keys -> Ok.
        let ree_i32_nn_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int32, false)),
        );
        let empty_struct_ree_val = new_null_array_for_schema_evolution(
            &DataType::Struct(vec![Field::new("r", ree_i32_nn_ty.clone(), false)].into()),
            0,
            true,
        )?;
        let dict_all_null: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![None, None]),
            empty_struct_ree_val,
        )?);
        let target_nullable_struct_ree_nn = Field::new(
            "s",
            DataType::Struct(vec![Field::new("r", ree_i32_nn_ty, false)].into()),
            true,
        );
        let out_all_null = cast_by_name(&dict_all_null, &target_nullable_struct_ree_nn)?;
        assert_eq!(out_all_null.len(), 2);
        assert_eq!(out_all_null.null_count(), 2);

        // 7. SchemaEvolutionDefaultExpr / field_default_array with REE(Int16, Int32) default on 32_768 rows.
        let default_ree_field = Field::new(
            "r",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int16, false)),
                Arc::new(Field::new("values", DataType::Int32, true)),
            ),
            true,
        )
        .with_metadata(HashMap::from([(
            FIELD_DEFAULT_METADATA_KEY.to_string(),
            encode_field_default(&ScalarValue::Int32(Some(7)))?,
        )]));
        let default_err = field_default_array(&default_ree_field, 32_768).unwrap_err();
        assert!(
            default_err
                .to_string()
                .contains("Run end index out of range")
        );
        let default_expr = SchemaEvolutionDefaultExpr::try_new(Arc::new(default_ree_field))?;
        let batch_32768 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1; 32_768]))],
        )?;
        let eval_err = default_expr.evaluate(&batch_32768).unwrap_err();
        assert!(eval_err.to_string().contains("Run end index out of range"));
        Ok(())
    }

    #[test]
    fn overlapping_list_view_avoids_compaction_and_offset_overflow() -> Result<()> {
        use datafusion::physical_expr_adapter::BatchAdapterFactory;

        // 1,001 rows all viewing [0..2_147_484]: sum of sizes = 2_149_631_484 > i32::MAX,
        // while the backing values buffer is only 2_147_484 elements (~8.5 MB).
        let shared_len = 2_147_484_usize;
        let num_rows = 1_001_usize;
        let shared_i32_values: ArrayRef = Arc::new(Int32Array::from(vec![7_i32; shared_len]));
        let item_i32_nn = Arc::new(Field::new("item", DataType::Int32, false));
        let item_i32_null = Arc::new(Field::new("item", DataType::Int32, true));
        let item_i64_nn = Arc::new(Field::new("item", DataType::Int64, false));

        let lv_nn: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::clone(&item_i32_nn),
            ScalarBuffer::from(vec![0_i32; num_rows]),
            ScalarBuffer::from(vec![shared_len as i32; num_rows]),
            Arc::clone(&shared_i32_values),
            None,
        )?);
        let target_lv_i32_nn = Field::new("lv", DataType::ListView(Arc::clone(&item_i32_nn)), true);
        let target_lv_i64_nn = Field::new("lv", DataType::ListView(Arc::clone(&item_i64_nn)), true);

        // R1.1: Same-type ListView<Int32 NOT NULL> -> ListView<Int32 NOT NULL>
        let out_same = cast_by_name(&lv_nn, &target_lv_i32_nn)?;
        let out_same_lv = out_same.as_any().downcast_ref::<ListViewArray>().unwrap();
        assert_eq!(out_same_lv.len(), num_rows);
        assert_eq!(out_same_lv.values().len(), shared_len);

        // R1.2: Cast ListView<Int32 NOT NULL> -> ListView<Int64 NOT NULL>
        let out_cast = cast_by_name(&lv_nn, &target_lv_i64_nn)?;
        let out_cast_lv = out_cast.as_any().downcast_ref::<ListViewArray>().unwrap();
        assert_eq!(out_cast_lv.len(), num_rows);
        assert_eq!(out_cast_lv.values().len(), shared_len);

        // R1.3: Cast ListView<Int32 NULL> (0 nulls) -> ListView<Int64 NOT NULL>
        let lv_nullable: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::clone(&item_i32_null),
            ScalarBuffer::from(vec![0_i32; num_rows]),
            ScalarBuffer::from(vec![shared_len as i32; num_rows]),
            Arc::clone(&shared_i32_values),
            None,
        )?);
        let out_null_to_nn = cast_by_name(&lv_nullable, &target_lv_i64_nn)?;
        assert_eq!(
            out_null_to_nn
                .as_any()
                .downcast_ref::<ListViewArray>()
                .unwrap()
                .values()
                .len(),
            shared_len
        );

        // R1.4: SchemaEvolutionPhysicalExprAdapterFactory / BatchAdapter same-type ListView<Int32 NOT NULL>
        let phys_schema = Arc::new(Schema::new(vec![target_lv_i32_nn.clone()]));
        let batch_adapter = BatchAdapterFactory::new(Arc::clone(&phys_schema))
            .with_adapter_factory(Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {}))
            .make_adapter(&phys_schema)?;
        let batch = RecordBatch::try_new(phys_schema, vec![Arc::clone(&lv_nn)])?;
        let adapted = batch_adapter.adapt_batch(&batch)?;
        assert_eq!(adapted.num_rows(), num_rows);
        assert_eq!(
            adapted
                .column(0)
                .as_any()
                .downcast_ref::<ListViewArray>()
                .unwrap()
                .values()
                .len(),
            shared_len
        );

        // R6.1: Same-type Struct<lv: ListView<Int32 NOT NULL>>
        let struct_lv: ArrayRef = Arc::new(StructArray::try_new(
            vec![target_lv_i32_nn.clone()].into(),
            vec![Arc::clone(&lv_nn)],
            None,
        )?);
        let target_struct_lv = Field::new(
            "s",
            DataType::Struct(vec![target_lv_i32_nn.clone()].into()),
            true,
        );
        let out_struct = cast_by_name(&struct_lv, &target_struct_lv)?;
        assert_eq!(out_struct.len(), num_rows);

        // R7.1: Overlapping LargeListView<Int32 NOT NULL> -> ListView<Int32 NOT NULL>
        let llv_nn: ArrayRef = Arc::new(LargeListViewArray::try_new(
            Arc::clone(&item_i32_nn),
            ScalarBuffer::from(vec![0_i64; num_rows]),
            ScalarBuffer::from(vec![shared_len as i64; num_rows]),
            Arc::clone(&shared_i32_values),
            None,
        )?);
        let out_llv_to_lv = cast_by_name(&llv_nn, &target_lv_i32_nn)?;
        let out_llv_to_lv = out_llv_to_lv
            .as_any()
            .downcast_ref::<ListViewArray>()
            .unwrap();
        assert_eq!(out_llv_to_lv.len(), num_rows);
        assert_eq!(out_llv_to_lv.values().len(), shared_len);

        // R1.6: Zero memory amplification on 4,000 overlapping rows sharing 4 elements
        let small_lv: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::clone(&item_i32_nn),
            ScalarBuffer::from(vec![0_i32; 4_000]),
            ScalarBuffer::from(vec![4_i32; 4_000]),
            Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
            None,
        )?);
        let out_small = cast_by_name(&small_lv, &target_lv_i64_nn)?;
        let out_small_lv = out_small.as_any().downcast_ref::<ListViewArray>().unwrap();
        assert_eq!(out_small_lv.len(), 4_000);
        assert_eq!(out_small_lv.values().len(), 4);

        // Overlapping ListView<Map<Int32 NOT NULL, Int32> NOT NULL> (empty maps, 0 nulls)
        let map_entries_field = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int32, false),
                    Field::new("value", DataType::Int32, true),
                ]
                .into(),
            ),
            false,
        ));
        let empty_map_entries = StructArray::try_new(
            vec![
                Field::new("key", DataType::Int32, false),
                Field::new("value", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                Arc::new(Int32Array::from(Vec::<Option<i32>>::new())) as ArrayRef,
            ],
            None,
        )?;
        let map_values: ArrayRef = Arc::new(MapArray::try_new(
            Arc::clone(&map_entries_field),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32; shared_len + 1])),
            empty_map_entries,
            None,
            false,
        )?);
        let map_item_field = Arc::new(Field::new(
            "item",
            DataType::Map(map_entries_field, false),
            false,
        ));
        let lv_map: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::clone(&map_item_field),
            ScalarBuffer::from(vec![0_i32; num_rows]),
            ScalarBuffer::from(vec![shared_len as i32; num_rows]),
            map_values,
            None,
        )?);
        let target_lv_map = Field::new("lv_map", DataType::ListView(map_item_field), true);
        let out_lv_map = cast_by_name(&lv_map, &target_lv_map)?;
        assert_eq!(
            out_lv_map
                .as_any()
                .downcast_ref::<ListViewArray>()
                .unwrap()
                .values()
                .len(),
            shared_len
        );

        // Gapped overlapping ListView with an unreferenced NULL in the gap succeeds cleanly
        // (both same-type and cast) without duplicating overlapping rows.
        let gapped_vals: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(2),
            None, // unreferenced gap
            Some(3),
            Some(4),
        ]));
        let mut gapped_offsets = Vec::with_capacity(200);
        let mut gapped_sizes = Vec::with_capacity(200);
        for i in 0..200 {
            if i % 2 == 0 {
                gapped_offsets.push(0_i32);
                gapped_sizes.push(2_i32);
            } else {
                gapped_offsets.push(3_i32);
                gapped_sizes.push(2_i32);
            }
        }
        let gapped_lv: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::clone(&item_i32_null),
            ScalarBuffer::from(gapped_offsets.clone()),
            ScalarBuffer::from(gapped_sizes.clone()),
            Arc::clone(&gapped_vals),
            None,
        )?);
        let out_gapped_cast = cast_by_name(&gapped_lv, &target_lv_i64_nn)?;
        let out_gapped_cast_lv = out_gapped_cast
            .as_any()
            .downcast_ref::<ListViewArray>()
            .unwrap();
        assert_eq!(out_gapped_cast_lv.len(), 200);
        assert_eq!(out_gapped_cast_lv.values().len(), 4);
        assert_eq!(
            out_gapped_cast_lv
                .values()
                .as_primitive::<Int64Type>()
                .values()
                .as_ref(),
            &[1_i64, 2, 3, 4]
        );
        assert_eq!(out_gapped_cast_lv.value_offsets()[0], 0);
        assert_eq!(out_gapped_cast_lv.value_offsets()[1], 2);

        // Same-type validation on gapped ListView with unreferenced NULL in gap succeeds.
        let gapped_same_lv: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::clone(&item_i32_null),
            ScalarBuffer::from(gapped_offsets),
            ScalarBuffer::from(gapped_sizes),
            Arc::clone(&gapped_vals),
            None,
        )?);
        validate_same_type_list_view_nullability::<i32>(
            &gapped_same_lv,
            item_i32_nn.as_ref(),
            "lv",
            None,
        )?;

        // Active NULL inside ListView is still rejected cleanly on both cast and same-type paths.
        let active_null_lv: ArrayRef = Arc::new(ListViewArray::try_new(
            Arc::clone(&item_i32_null),
            ScalarBuffer::from(vec![0_i32, 3_i32]),
            ScalarBuffer::from(vec![3_i32, 2_i32]), // row 0 includes index 2 (NULL)
            gapped_vals,
            None,
        )?);
        assert!(cast_by_name(&active_null_lv, &target_lv_i64_nn).is_err());
        let err = validate_same_type_list_view_nullability::<i32>(
            &active_null_lv,
            item_i32_nn.as_ref(),
            "lv",
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("declared as non-nullable"));
        Ok(())
    }

    #[test]
    fn dictionary_null_keys_into_struct_or_fsl_wrapping_non_nullable_union_or_ree() -> Result<()> {
        let union_i32_nn_fields: UnionFields =
            [(0, Arc::new(Field::new("a", DataType::Int32, false)))]
                .into_iter()
                .collect();
        let union_i64_nn_fields: UnionFields =
            [(0, Arc::new(Field::new("a", DataType::Int64, false)))]
                .into_iter()
                .collect();
        let ree_i64_nn_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int64, false)),
        );

        let union_sparse_1: ArrayRef = Arc::new(UnionArray::try_new(
            union_i32_nn_fields.clone(),
            vec![0_i8].into(),
            None,
            vec![Arc::new(Int32Array::from(vec![42])) as ArrayRef],
        )?);
        let union_dense_1: ArrayRef = Arc::new(UnionArray::try_new(
            union_i32_nn_fields.clone(),
            vec![0_i8].into(),
            Some(vec![0_i32].into()),
            vec![Arc::new(Int32Array::from(vec![42])) as ArrayRef],
        )?);
        let ree_1: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1]),
            &Int32Array::from(vec![42]),
        )?);

        // G1.1: Dict<Int32, Struct<u: Union(Sparse & Dense, 0: Int32 NN) NN>> -> nullable Struct
        for (mode, union_val) in [
            (UnionMode::Sparse, Arc::clone(&union_sparse_1)),
            (UnionMode::Dense, Arc::clone(&union_dense_1)),
        ] {
            let struct_val: ArrayRef = Arc::new(StructArray::try_new(
                vec![Field::new("u", union_val.data_type().clone(), false)].into(),
                vec![union_val],
                None,
            )?);
            let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![Some(0), None]),
                struct_val,
            )?);
            let target_nullable = Field::new(
                "s",
                DataType::Struct(
                    vec![Field::new(
                        "u",
                        DataType::Union(union_i64_nn_fields.clone(), mode),
                        false,
                    )]
                    .into(),
                ),
                true,
            );
            let out = cast_by_name(&dict, &target_nullable)?;
            assert_eq!(out.len(), 2);
            assert!(out.is_valid(0));
            assert!(out.is_null(1));

            // Unmasked null key into NON-nullable Struct fails with clean non-nullable error.
            let target_nn = target_nullable.clone().with_nullable(false);
            let err = cast_by_name(&dict, &target_nn).unwrap_err();
            assert!(
                err.to_string().contains("declared as non-nullable"),
                "unexpected error: {err}"
            );

            // H2.1: Outer Struct masking row 1 allows Dict -> non-nullable & nullable Struct<u: Union NN>.
            for inner_nullable in [false, true] {
                let outer: ArrayRef = Arc::new(StructArray::try_new(
                    vec![Field::new("x", dict.data_type().clone(), true)].into(),
                    vec![Arc::clone(&dict)],
                    Some(NullBuffer::from(vec![true, false])),
                )?);
                let outer_target = Field::new(
                    "outer",
                    DataType::Struct(
                        vec![
                            target_nullable
                                .clone()
                                .with_name("x")
                                .with_nullable(inner_nullable),
                        ]
                        .into(),
                    ),
                    true,
                );
                let out_outer = cast_by_name(&outer, &outer_target)?;
                assert_eq!(out_outer.len(), 2);
                assert!(out_outer.is_valid(0));
                assert!(out_outer.is_null(1));
            }
        }

        // G1.2 + H2.2: Dict<Int32, Struct<r: REE<Int32, Int32 NN> NN>> -> nullable & parent-masked Struct
        let struct_ree_val: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("r", ree_1.data_type().clone(), false)].into(),
            vec![Arc::clone(&ree_1)],
            None,
        )?);
        let dict_struct_ree: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None]),
            struct_ree_val,
        )?);
        let target_struct_ree = Field::new(
            "s",
            DataType::Struct(vec![Field::new("r", ree_i64_nn_ty.clone(), false)].into()),
            true,
        );
        let out_ree = cast_by_name(&dict_struct_ree, &target_struct_ree)?;
        assert_eq!(out_ree.len(), 2);
        assert!(out_ree.is_valid(0));
        assert!(out_ree.is_null(1));

        for inner_nullable in [false, true] {
            let outer: ArrayRef = Arc::new(StructArray::try_new(
                vec![Field::new("x", dict_struct_ree.data_type().clone(), true)].into(),
                vec![Arc::clone(&dict_struct_ree)],
                Some(NullBuffer::from(vec![true, false])),
            )?);
            let outer_target = Field::new(
                "outer",
                DataType::Struct(
                    vec![
                        target_struct_ree
                            .clone()
                            .with_name("x")
                            .with_nullable(inner_nullable),
                    ]
                    .into(),
                ),
                true,
            );
            let out_outer = cast_by_name(&outer, &outer_target)?;
            assert_eq!(out_outer.len(), 2);
            assert!(out_outer.is_valid(0));
            assert!(out_outer.is_null(1));
        }

        // Deeply nested: Dict -> nullable Struct<inner: Struct<u: Union NN> NN>
        let inner_struct: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("u", union_sparse_1.data_type().clone(), false)].into(),
            vec![Arc::clone(&union_sparse_1)],
            None,
        )?);
        let nested_struct: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("inner", inner_struct.data_type().clone(), false)].into(),
            vec![inner_struct],
            None,
        )?);
        let dict_nested: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None]),
            nested_struct,
        )?);
        let target_nested = Field::new(
            "outer",
            DataType::Struct(
                vec![Field::new(
                    "inner",
                    DataType::Struct(
                        vec![Field::new(
                            "u",
                            DataType::Union(union_i64_nn_fields.clone(), UnionMode::Sparse),
                            false,
                        )]
                        .into(),
                    ),
                    false,
                )]
                .into(),
            ),
            true,
        );
        let out_nested = cast_by_name(&dict_nested, &target_nested)?;
        assert_eq!(out_nested.len(), 2);
        assert!(out_nested.is_valid(0));
        assert!(out_nested.is_null(1));

        // G1.3: Dict<Int32, FixedSizeList<Union(0: Int32 NN) NN, 2>> -> nullable & parent-masked FSL
        let union_2: ArrayRef = Arc::new(UnionArray::try_new(
            union_i32_nn_fields,
            vec![0_i8, 0_i8].into(),
            None,
            vec![Arc::new(Int32Array::from(vec![10, 20])) as ArrayRef],
        )?);
        let fsl_union_val: ArrayRef = Arc::new(FixedSizeListArray::try_new(
            Arc::new(Field::new("item", union_2.data_type().clone(), false)),
            2,
            union_2,
            None,
        )?);
        let dict_fsl_union: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None]),
            fsl_union_val,
        )?);
        let target_fsl_union = Field::new(
            "f",
            DataType::FixedSizeList(
                Arc::new(Field::new(
                    "item",
                    DataType::Union(union_i64_nn_fields, UnionMode::Sparse),
                    false,
                )),
                2,
            ),
            true,
        );
        let out_fsl_union = cast_by_name(&dict_fsl_union, &target_fsl_union)?;
        assert_eq!(out_fsl_union.len(), 2);
        assert!(out_fsl_union.is_valid(0));
        assert!(out_fsl_union.is_null(1));

        let outer_fsl_union: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("f", dict_fsl_union.data_type().clone(), true)].into(),
            vec![dict_fsl_union],
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let outer_fsl_union_target = Field::new(
            "s",
            DataType::Struct(vec![target_fsl_union.with_nullable(false)].into()),
            true,
        );
        let out_outer_fsl_union = cast_by_name(&outer_fsl_union, &outer_fsl_union_target)?;
        assert_eq!(out_outer_fsl_union.len(), 2);
        assert!(out_outer_fsl_union.is_valid(0));
        assert!(out_outer_fsl_union.is_null(1));

        // G1.4: Dict<Int32, FixedSizeList<REE<Int32, Int32 NN> NN, 2>> -> nullable & parent-masked FSL
        let ree_2: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2]),
            &Int32Array::from(vec![77]),
        )?);
        let fsl_ree_val: ArrayRef = Arc::new(FixedSizeListArray::try_new(
            Arc::new(Field::new("item", ree_2.data_type().clone(), false)),
            2,
            ree_2,
            None,
        )?);
        let dict_fsl_ree: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None]),
            fsl_ree_val,
        )?);
        let target_fsl_ree = Field::new(
            "f",
            DataType::FixedSizeList(Arc::new(Field::new("item", ree_i64_nn_ty, false)), 2),
            true,
        );
        let out_fsl_ree = cast_by_name(&dict_fsl_ree, &target_fsl_ree)?;
        assert_eq!(out_fsl_ree.len(), 2);
        assert!(out_fsl_ree.is_valid(0));
        assert!(out_fsl_ree.is_null(1));

        let outer_fsl_ree: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("f", dict_fsl_ree.data_type().clone(), true)].into(),
            vec![dict_fsl_ree],
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let outer_fsl_ree_target = Field::new(
            "s",
            DataType::Struct(vec![target_fsl_ree.with_nullable(false)].into()),
            true,
        );
        let out_outer_fsl_ree = cast_by_name(&outer_fsl_ree, &outer_fsl_ree_target)?;
        assert_eq!(out_outer_fsl_ree.len(), 2);
        assert!(out_outer_fsl_ree.is_valid(0));
        assert!(out_outer_fsl_ree.is_null(1));
        Ok(())
    }

    #[test]
    fn dictionary_null_keys_union_first_nullable_arm_rejects_null_take_indices() -> Result<()> {
        // Arrow's union_null_type_id selects the FIRST nullable arm that can hold nulls
        // (matching `target_type_can_hold_nulls`), even when that arm is a Struct/FSL whose
        // descendant rejects null take indices and a later arm (e.g. Int64 NULL) would accept
        // them. Both `Dict -> nullable Struct<u: U>` and parent-masked `Dict -> U` must succeed
        // for Sparse and Dense unions.
        let inner_union_i32_nn_fields: UnionFields =
            [(0, Arc::new(Field::new("a", DataType::Int32, false)))]
                .into_iter()
                .collect();
        let inner_union_i64_nn_fields: UnionFields =
            [(0, Arc::new(Field::new("a", DataType::Int64, false)))]
                .into_iter()
                .collect();

        for mode in [UnionMode::Sparse, UnionMode::Dense] {
            let inner_offsets = matches!(mode, UnionMode::Dense).then(|| vec![0_i32].into());
            let inner_union_val: ArrayRef = Arc::new(UnionArray::try_new(
                inner_union_i32_nn_fields.clone(),
                vec![0_i8].into(),
                inner_offsets,
                vec![Arc::new(Int32Array::from(vec![42])) as ArrayRef],
            )?);
            let arm0_struct_val: ArrayRef = Arc::new(StructArray::try_new(
                vec![Field::new("u", inner_union_val.data_type().clone(), false)].into(),
                vec![inner_union_val],
                None,
            )?);
            let arm1_int_val: ArrayRef = Arc::new(Int32Array::from(vec![7]));

            let src_union_fields: UnionFields = [
                (
                    0,
                    Arc::new(Field::new("s", arm0_struct_val.data_type().clone(), true)),
                ),
                (1, Arc::new(Field::new("i", DataType::Int32, true))),
            ]
            .into_iter()
            .collect();
            let outer_offsets = matches!(mode, UnionMode::Dense).then(|| vec![0_i32].into());
            let union_val: ArrayRef = Arc::new(UnionArray::try_new(
                src_union_fields,
                vec![0_i8].into(),
                outer_offsets,
                vec![arm0_struct_val, arm1_int_val],
            )?);

            let target_union_fields: UnionFields = [
                (
                    0,
                    Arc::new(Field::new(
                        "s",
                        DataType::Struct(
                            vec![Field::new(
                                "u",
                                DataType::Union(inner_union_i64_nn_fields.clone(), mode),
                                false,
                            )]
                            .into(),
                        ),
                        true,
                    )),
                ),
                (1, Arc::new(Field::new("i", DataType::Int64, true))),
            ]
            .into_iter()
            .collect();
            let target_union_ty = DataType::Union(target_union_fields, mode);

            // 1. Dict<Int32, Struct<u: U_i32>> -> nullable Struct<u: U_i64>
            let struct_val: ArrayRef = Arc::new(StructArray::try_new(
                vec![Field::new("u", union_val.data_type().clone(), true)].into(),
                vec![Arc::clone(&union_val)],
                None,
            )?);
            let dict_struct: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![Some(0), None]),
                struct_val,
            )?);
            let target_nullable_struct = Field::new(
                "outer",
                DataType::Struct(vec![Field::new("u", target_union_ty.clone(), true)].into()),
                true,
            );
            let out_struct = cast_by_name(&dict_struct, &target_nullable_struct)?;
            assert_eq!(out_struct.len(), 2);
            assert!(out_struct.is_valid(0));
            assert!(out_struct.is_null(1));

            // 2. Parent-masked Struct<u: Dict<Int32, U_i32>> -> Struct<u: U_i64>
            let dict_union: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![Some(0), None]),
                union_val,
            )?);
            for inner_nullable in [false, true] {
                let outer_masked: ArrayRef = Arc::new(StructArray::try_new(
                    vec![Field::new("u", dict_union.data_type().clone(), true)].into(),
                    vec![Arc::clone(&dict_union)],
                    Some(NullBuffer::from(vec![true, false])),
                )?);
                let target_outer_masked = Field::new(
                    "outer",
                    DataType::Struct(
                        vec![Field::new("u", target_union_ty.clone(), inner_nullable)].into(),
                    ),
                    true,
                );
                let out_masked = cast_by_name(&outer_masked, &target_outer_masked)?;
                assert_eq!(out_masked.len(), 2);
                assert!(out_masked.is_valid(0));
                assert!(out_masked.is_null(1));
            }
        }
        Ok(())
    }

    #[test]
    fn struct_field_index_matches_find_matching_struct_field_all_variants() -> Result<()> {
        // 1. Name: exact match, first-wins on duplicate physical fields
        let name_source = vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("A", DataType::Int64, true)),
            Arc::new(Field::new("a", DataType::Utf8, true)),
        ];
        let name_index = StructFieldIndex::new(&name_source, StructFieldMatching::Name);
        for target_name in ["a", "A", "missing"] {
            let target = Field::new(target_name, DataType::Int32, true);
            assert_eq!(
                name_index.find_matching_field(&target)?,
                find_matching_struct_field(&name_source, &target, StructFieldMatching::Name)?
            );
        }

        // 2. CaseInsensitiveName: ambiguity error parity, unqueried ambiguity allowed, Unicode casing
        let ci_source = vec![
            Arc::new(Field::new("foo", DataType::Int32, true)),
            Arc::new(Field::new("FOO", DataType::Int32, true)),
            Arc::new(Field::new("über", DataType::Int32, true)),
            Arc::new(Field::new("i\u{307}d", DataType::Int32, true)),
        ];
        let ci_index = StructFieldIndex::new(&ci_source, StructFieldMatching::CaseInsensitiveName);
        for target_name in ["ÜBER", "İD", "missing"] {
            let target = Field::new(target_name, DataType::Int32, true);
            assert_eq!(
                ci_index.find_matching_field(&target)?,
                find_matching_struct_field(
                    &ci_source,
                    &target,
                    StructFieldMatching::CaseInsensitiveName
                )?
            );
        }
        let ambig_target = Field::new("Foo", DataType::Int32, true);
        let idx_err = ci_index
            .find_matching_field(&ambig_target)
            .expect_err("expected ambiguity error")
            .to_string();
        let ref_err = find_matching_struct_field(
            &ci_source,
            &ambig_target,
            StructFieldMatching::CaseInsensitiveName,
        )
        .expect_err("expected ambiguity error")
        .to_string();
        assert_eq!(idx_err, ref_err);
        assert!(idx_err.contains("Multiple physical fields match 'Foo'"));

        // 3. PhysicalName: metadata lookup, missing metadata returns None, first-wins on dupes
        let phys_source = vec![
            Arc::new(Field::new("col_1", DataType::Int32, true)),
            Arc::new(Field::new("col_1", DataType::Int64, true)),
            Arc::new(Field::new("col_2", DataType::Utf8, true)),
        ];
        let phys_index = StructFieldIndex::new(&phys_source, StructFieldMatching::PhysicalName);
        let phys_targets = [
            Field::new("logical_a", DataType::Int32, true).with_metadata(HashMap::from([(
                DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "col_1".to_string(),
            )])),
            Field::new("logical_b", DataType::Utf8, true).with_metadata(HashMap::from([(
                DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "col_2".to_string(),
            )])),
            Field::new("logical_no_meta", DataType::Int32, true),
            Field::new("logical_missing", DataType::Int32, true).with_metadata(HashMap::from([(
                DELTA_COLUMN_MAPPING_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "col_999".to_string(),
            )])),
        ];
        for target in &phys_targets {
            assert_eq!(
                phys_index.find_matching_field(target)?,
                find_matching_struct_field(
                    &phys_source,
                    target,
                    StructFieldMatching::PhysicalName
                )?
            );
        }

        // 4. FieldId: unique ID, duplicate ID error, alias match, duplicate alias strings,
        //    multi-alias collision, duplicate unidentified collision, malformed alias JSON
        let fid_source = vec![
            field_with_id("id1_a", PARQUET_FIELD_ID_META_KEY, 1),
            field_with_id("id2_a", PARQUET_FIELD_ID_META_KEY, 2),
            field_with_id("id2_b", PARQUET_FIELD_ID_META_KEY, 2),
            field_with_id("dup_phys", PARQUET_FIELD_ID_META_KEY, 3),
            Arc::new(Field::new("dup_phys", DataType::Int32, true)),
            Arc::new(Field::new("unid_a", DataType::Int32, true)),
            Arc::new(Field::new("unid_b", DataType::Int32, true)),
            Arc::new(Field::new("unid_dup", DataType::Int32, true)),
            Arc::new(Field::new("unid_dup", DataType::Int32, true)),
        ];
        let fid_index = StructFieldIndex::new(&fid_source, StructFieldMatching::FieldId);
        // Exact physical name opt-in matches both identified and unidentified fields, and ignores
        // malformed aliases JSON when taking the physical-name path.
        for phys_target in [
            Field::new("x", DataType::Int32, true).with_metadata(HashMap::from([
                (
                    FIELD_PHYSICAL_NAME_METADATA_KEY.to_string(),
                    "id1_a".to_string(),
                ),
                (FIELD_ALIASES_METADATA_KEY.to_string(), "{bad".to_string()),
            ])),
            Field::new("x", DataType::Int32, true).with_metadata(HashMap::from([(
                FIELD_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "unid_a".to_string(),
            )])),
            Field::new("x", DataType::Int32, true).with_metadata(HashMap::from([(
                FIELD_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "missing".to_string(),
            )])),
        ] {
            assert_eq!(
                fid_index.find_matching_field(&phys_target)?,
                find_matching_struct_field(
                    &fid_source,
                    &phys_target,
                    StructFieldMatching::FieldId
                )?
            );
        }
        // Unique field ID matches even if aliases JSON is malformed (never parsed on ID hit)
        let id1_malformed_alias =
            Field::new("x", DataType::Int32, true).with_metadata(HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
                (FIELD_ALIASES_METADATA_KEY.to_string(), "{bad".to_string()),
            ]));
        assert_eq!(
            fid_index.find_matching_field(&id1_malformed_alias)?,
            find_matching_struct_field(
                &fid_source,
                &id1_malformed_alias,
                StructFieldMatching::FieldId
            )?
        );
        // Duplicate alias strings referring to same physical column are NOT ambiguous
        let dup_alias_same_col =
            Field::new("x", DataType::Int32, true).with_metadata(HashMap::from([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                r#"["unid_a","unid_a"]"#.to_string(),
            )]));
        assert_eq!(
            fid_index.find_matching_field(&dup_alias_same_col)?,
            find_matching_struct_field(
                &fid_source,
                &dup_alias_same_col,
                StructFieldMatching::FieldId
            )?
        );
        // Error parity for duplicate ID, multi-alias match, and duplicate unidentified field
        let fid_error_targets = [
            Field::new("dup_id", DataType::Int32, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2".to_string(),
            )])),
            Field::new("multi_alias", DataType::Int32, true).with_metadata(HashMap::from([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                r#"["unid_a","unid_b"]"#.to_string(),
            )])),
            Field::new("dup_unid", DataType::Int32, true).with_metadata(HashMap::from([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                r#"["unid_dup"]"#.to_string(),
            )])),
            Field::new("dup_phys", DataType::Int32, true).with_metadata(HashMap::from([(
                FIELD_PHYSICAL_NAME_METADATA_KEY.to_string(),
                "dup_phys".to_string(),
            )])),
            Field::new("bad_json", DataType::Int32, true).with_metadata(HashMap::from([(
                FIELD_ALIASES_METADATA_KEY.to_string(),
                "{bad".to_string(),
            )])),
        ];
        for target in &fid_error_targets {
            let idx_err = fid_index
                .find_matching_field(target)
                .expect_err("expected error")
                .to_string();
            let ref_err =
                find_matching_struct_field(&fid_source, target, StructFieldMatching::FieldId)
                    .expect_err("expected error")
                    .to_string();
            assert_eq!(idx_err, ref_err);
        }
        Ok(())
    }

    #[test]
    fn cast_from_dictionary_unreferenced_nulls_primitive_and_nested_targets() -> Result<()> {
        let cast_with_mode =
            |array: &ArrayRef, target: &Field, mode: SchemaEvolutionCastMode| -> Result<ArrayRef> {
                let casted = cast_array_with_schema_evolution_inner(
                    array,
                    None,
                    target,
                    None,
                    &DEFAULT_CAST_OPTIONS,
                    StructFieldMatching::Name,
                    mode,
                )?;
                validate_top_level_nullability(&casted, target)?;
                Ok(casted)
            };

        // 1. Dictionary<Int32, Int32> with unreferenced NULL in values -> Int64 (nullable & NOT NULL)
        let dict_unreferenced_null: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0]),
            Arc::new(Int32Array::from(vec![Some(10), None])),
        )?);
        let dict_referenced_null: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(Int32Array::from(vec![Some(10), None])),
        )?);
        for cast_mode in [
            SchemaEvolutionCastMode::Parquet,
            SchemaEvolutionCastMode::RelaxedTimezone,
            SchemaEvolutionCastMode::Strict,
        ] {
            for nullable in [true, false] {
                let target = Field::new("x", DataType::Int64, nullable);
                let out = cast_with_mode(&dict_unreferenced_null, &target, cast_mode)?;
                assert_eq!(out.as_primitive::<Int64Type>().values().as_ref(), &[10, 10]);
                assert_eq!(out.null_count(), 0);

                let ref_res = cast_with_mode(&dict_referenced_null, &target, cast_mode);
                if nullable {
                    let arr = ref_res?;
                    assert_eq!(arr.null_count(), 1);
                    assert_eq!(arr.as_primitive::<Int64Type>().value(0), 10);
                    assert!(arr.is_null(1));
                } else {
                    assert!(ref_res.is_err());
                }
            }
        }

        // 2. Primitive dictionary inside a parent-masked nullable Struct:
        //    row 1 is NULL in outer struct, masking the referenced NULL in dict values.
        let masked_outer: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new(
                "x",
                dict_referenced_null.data_type().clone(),
                true,
            )]
            .into(),
            vec![Arc::clone(&dict_referenced_null)],
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let target_outer = Field::new(
            "s",
            DataType::Struct(vec![Field::new("x", DataType::Int64, false)].into()),
            true,
        );
        let out_masked = cast_with_mode(
            &masked_outer,
            &target_outer,
            SchemaEvolutionCastMode::Parquet,
        )?;
        assert!(out_masked.is_valid(0));
        assert!(out_masked.is_null(1));

        // 3. Dictionary<Int32, Struct<a: Int32>> with unreferenced entry having a = NULL
        //    -> Struct<a: Int64 NOT NULL> (both nullable and non-nullable outer struct)
        let struct_vals: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("a", DataType::Int32, true)].into(),
            vec![Arc::new(Int32Array::from(vec![Some(42), None]))],
            None,
        )?);
        let dict_struct_unreferenced: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0]),
            Arc::clone(&struct_vals),
        )?);
        let dict_struct_referenced: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            struct_vals,
        )?);
        for outer_nullable in [true, false] {
            let target_struct = Field::new(
                "s",
                DataType::Struct(vec![Field::new("a", DataType::Int64, false)].into()),
                outer_nullable,
            );
            let out = cast_with_mode(
                &dict_struct_unreferenced,
                &target_struct,
                SchemaEvolutionCastMode::Parquet,
            )?;
            assert_eq!(out.null_count(), 0);
            assert_eq!(
                out.as_struct()
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .as_ref(),
                &[42, 42]
            );
            assert!(
                cast_with_mode(
                    &dict_struct_referenced,
                    &target_struct,
                    SchemaEvolutionCastMode::Parquet,
                )
                .is_err()
            );
        }

        // 4. Dictionary<Int32, Null> -> primitive Int64 (nullable succeeds, NOT NULL fails)
        let dict_null_vals: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0]),
            Arc::new(NullArray::new(1)),
        )?);
        let nullable_i64 = Field::new("x", DataType::Int64, true);
        let out_null = cast_with_mode(
            &dict_null_vals,
            &nullable_i64,
            SchemaEvolutionCastMode::Parquet,
        )?;
        assert_eq!(out_null.null_count(), 2);
        let non_null_i64 = Field::new("x", DataType::Int64, false);
        assert!(
            cast_with_mode(
                &dict_null_vals,
                &non_null_i64,
                SchemaEvolutionCastMode::Parquet,
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn struct_exact_positional_names_widens_duplicate_and_case_variant_fields() -> Result<()> {
        // 1. Case-variant struct fields (`a`, `A`): exact positional widening from NOT NULL to
        //    NULLABLE succeeds under CaseInsensitiveName while preserving both columns.
        let case_source_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("A", DataType::Utf8, false),
        ]);
        let case_target_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("A", DataType::Utf8, true),
        ]);
        let case_source_field = Arc::new(Field::new(
            "s",
            DataType::Struct(case_source_fields.clone()),
            true,
        ));
        let case_target_field = Field::new("s", DataType::Struct(case_target_fields), true);
        validate_parquet_field(
            "s",
            &case_target_field,
            &case_source_field,
            StructFieldMatching::CaseInsensitiveName,
        )?;
        assert!(can_cast_field_with_schema_evolution(
            &case_source_field,
            &case_target_field,
            StructFieldMatching::CaseInsensitiveName,
            SchemaEvolutionCastMode::Parquet,
        )?);
        let case_source_array: ArrayRef = Arc::new(StructArray::try_new(
            case_source_fields,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
            None,
        )?);
        let case_casted = cast_array_with_schema_evolution_inner(
            &case_source_array,
            Some(&case_source_field),
            &case_target_field,
            None,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::CaseInsensitiveName,
            SchemaEvolutionCastMode::Parquet,
        )?;
        assert_eq!(
            case_casted
                .as_struct()
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .as_ref(),
            &[1, 2]
        );
        assert_eq!(
            case_casted
                .as_struct()
                .column(1)
                .as_string::<i32>()
                .value(0),
            "x"
        );
        assert_eq!(
            case_casted
                .as_struct()
                .column(1)
                .as_string::<i32>()
                .value(1),
            "y"
        );

        // 2. Duplicate struct field names (`a`, `a`): positional widening preserves distinct
        //    values and refuses DataFusion's name-based narrowing fast path.
        let dup_source_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("a", DataType::Int32, false),
        ]);
        let dup_target_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]);
        let dup_source_field = Arc::new(Field::new(
            "s",
            DataType::Struct(dup_source_fields.clone()),
            true,
        ));
        let dup_target_field = Field::new("s", DataType::Struct(dup_target_fields), true);
        assert!(!is_pure_name_structural_narrowing(
            &dup_source_field,
            &dup_target_field
        ));
        let dup_source_array: ArrayRef = Arc::new(StructArray::try_new(
            dup_source_fields,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
            None,
        )?);
        for matching in [
            StructFieldMatching::Name,
            StructFieldMatching::CaseInsensitiveName,
        ] {
            validate_parquet_field("s", &dup_target_field, &dup_source_field, matching)?;
            assert!(can_cast_field_with_schema_evolution(
                &dup_source_field,
                &dup_target_field,
                matching,
                SchemaEvolutionCastMode::Parquet,
            )?);
            let dup_casted = cast_array_with_schema_evolution_inner(
                &dup_source_array,
                Some(&dup_source_field),
                &dup_target_field,
                None,
                &DEFAULT_CAST_OPTIONS,
                matching,
                SchemaEvolutionCastMode::Parquet,
            )?;
            assert_eq!(
                dup_casted
                    .as_struct()
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .as_ref(),
                &[1, 2]
            );
            assert_eq!(
                dup_casted
                    .as_struct()
                    .column(1)
                    .as_primitive::<Int32Type>()
                    .values()
                    .as_ref(),
                &[10, 20]
            );
        }

        // 3. Subset projection with case-variant names still errors with ambiguity.
        let subset_target = Field::new(
            "s",
            DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, true)])),
            true,
        );
        let err = validate_parquet_field(
            "s",
            &subset_target,
            &case_source_field,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Multiple physical fields match"),
            "{err}"
        );
        let err = can_cast_field_with_schema_evolution(
            &case_source_field,
            &subset_target,
            StructFieldMatching::CaseInsensitiveName,
            SchemaEvolutionCastMode::Parquet,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Multiple physical fields match"),
            "{err}"
        );
        let err = cast_array_with_schema_evolution_inner(
            &case_source_array,
            Some(&case_source_field),
            &subset_target,
            None,
            &DEFAULT_CAST_OPTIONS,
            StructFieldMatching::CaseInsensitiveName,
            SchemaEvolutionCastMode::Parquet,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Multiple physical fields match"),
            "{err}"
        );

        Ok(())
    }
}
