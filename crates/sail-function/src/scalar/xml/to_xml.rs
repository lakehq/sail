// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion_common::config::ConfigOptions;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use quick_xml::Writer;
use quick_xml::events::attributes::Attribute;
use quick_xml::events::{BytesEnd, BytesStart, BytesText, Event};
use quick_xml::name::QName;
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::display::{
    spark_f32_to_string as format_single, spark_f64_to_string as format_double,
};

use crate::scalar::datetime::utils::common::{
    StringArgAccessor, is_empty_or_any_all_null, unpack_array_if_encoded,
};
use crate::scalar::utils::structured_temporal::{
    StructuredOptionsMap, StructuredTemporalOptions, format_temporal_value, resolve_encoded_cell,
};

/// Spark-compatible `to_xml` UDF. Serializes a StructArray into XML strings.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToXml {
    session_timezone: Arc<str>,
    signature: Signature,
}

#[derive(Debug)]
struct ToXmlOptions {
    row_tag: String,
    indent: String,
    validate_name: bool,
    array_element_name: String,
    attribute_prefix: String,
    value_tag: String,
    /// If Some(s), nulls are emitted as <field>s</field>. If None, they are omitted.
    null_value: Option<String>,
    temporal: StructuredTemporalOptions,
}

impl ToXmlOptions {
    pub const ROW_TAG_OPTION: &'static str = "rowTag";
    pub const ROW_TAG_DEFAULT: &'static str = "ROW";
    pub const ARRAY_ELEMENT_NAME_OPTION: &'static str = "arrayElementName";
    pub const ARRAY_ELEMENT_NAME_DEFAULT: &'static str = "item";
    pub const ATTRIBUTE_PREFIX_OPTION: &'static str = "attributePrefix";
    pub const ATTRIBUTE_PREFIX_DEFAULT: &'static str = "_";
    pub const VALUE_TAG_OPTION: &'static str = "valueTag";
    pub const VALUE_TAG_DEFAULT: &'static str = "_VALUE";
    pub const NULL_VALUE_OPTION: &'static str = "nullValue";

    fn from_options_map(
        options_map: &StructuredOptionsMap,
        session_timezone: &Arc<str>,
        config: &ConfigOptions,
    ) -> Result<Self> {
        let row_tag = options_map
            .get(Self::ROW_TAG_OPTION)
            .unwrap_or(Self::ROW_TAG_DEFAULT)
            .to_string();
        if row_tag.is_empty() {
            return plan_err!("`rowTag` option must not be empty");
        }
        if row_tag.starts_with('<') || row_tag.ends_with('>') {
            return plan_err!("`rowTag` must not include angle brackets");
        }

        let attribute_prefix = options_map
            .get(Self::ATTRIBUTE_PREFIX_OPTION)
            .unwrap_or(Self::ATTRIBUTE_PREFIX_DEFAULT)
            .to_string();
        if attribute_prefix.is_empty() {
            return plan_err!("`attributePrefix` must not be empty when writing XML");
        }

        let value_tag = options_map
            .get(Self::VALUE_TAG_OPTION)
            .unwrap_or(Self::VALUE_TAG_DEFAULT)
            .to_string();
        if value_tag.is_empty() {
            return plan_err!("`valueTag` must not be empty");
        }
        if value_tag == attribute_prefix {
            return plan_err!("`valueTag` and `attributePrefix` must not be equal");
        }

        let validate_name = match options_map
            .get("validateName")
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            None | Some("true") => true,
            Some("false") => false,
            _ => return plan_err!("`validateName` must be true or false"),
        };

        let temporal = StructuredTemporalOptions::from_options_map(
            session_timezone,
            config,
            options_map,
            true,
        )?;

        Ok(Self {
            row_tag,
            indent: options_map.get("indent").unwrap_or("    ").to_string(),
            validate_name,
            array_element_name: options_map
                .get(Self::ARRAY_ELEMENT_NAME_OPTION)
                .unwrap_or(Self::ARRAY_ELEMENT_NAME_DEFAULT)
                .to_string(),
            attribute_prefix,
            value_tag,
            null_value: options_map.get(Self::NULL_VALUE_OPTION).map(str::to_string),
            temporal,
        })
    }

    #[inline]
    fn is_attribute(&self, name: &str) -> bool {
        name.starts_with(self.attribute_prefix.as_str()) && name != self.value_tag
    }

    #[inline]
    fn strip_prefix<'a>(&self, name: &'a str) -> &'a str {
        name.strip_prefix(self.attribute_prefix.as_str())
            .unwrap_or(name)
    }
}

impl ToXml {
    pub const TO_XML_NAME: &'static str = "to_xml";

    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    fn column_name(args: &[datafusion_expr::Expr]) -> String {
        let Some(input) = args.first() else {
            return format!("{}()", Self::TO_XML_NAME);
        };
        format!("{}({})", Self::TO_XML_NAME, input.schema_name())
    }
}

impl Default for ToXml {
    fn default() -> Self {
        Self::new(Arc::from("UTC"))
    }
}

impl ScalarUDFImpl for ToXml {
    fn name(&self) -> &str {
        Self::TO_XML_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `StructsToXml.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/xmlExpressions.scala#L236>
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn schema_name(&self, args: &[datafusion_expr::Expr]) -> Result<String> {
        Ok(Self::column_name(args))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [first] => match unwrap_dictionary_and_ree(first) {
                dt @ DataType::Struct(_) => Ok(vec![dt.clone()]),
                other => plan_err!("`to_xml` first argument must be a struct, got {other}"),
            },
            [first, second] => {
                let first_leaf = match unwrap_dictionary_and_ree(first) {
                    dt @ DataType::Struct(_) => dt.clone(),
                    other => {
                        return plan_err!("`to_xml` first argument must be a struct, got {other}");
                    }
                };
                let second_leaf = match unwrap_dictionary_and_ree(second) {
                    dt @ (DataType::Map(_, _) | DataType::Null) => dt.clone(),
                    other => {
                        return plan_err!(
                            "`to_xml` second argument must be a map of options, got {other}"
                        );
                    }
                };
                Ok(vec![first_leaf, second_leaf])
            }
            _ => plan_err!("`to_xml` takes 1 or 2 arguments, got {}", arg_types.len()),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            config_options,
            ..
        } = args;
        if !(1..=2).contains(&args.len()) {
            return exec_err!("`to_xml` requires 1 or 2 arguments, got {}", args.len());
        }
        // Validate options eagerly before short-circuiting NULL or empty batches.
        let options_map = match args.get(1) {
            Some(opts_col) => StructuredOptionsMap::parse_columnar(opts_col, false, false)?,
            None => StructuredOptionsMap::default(),
        };
        let options = ToXmlOptions::from_options_map(
            &options_map,
            &self.session_timezone,
            config_options.as_ref(),
        )?;
        let Some(first_arg) = args.first() else {
            return exec_err!("`to_xml` requires 1 or 2 arguments, got 0");
        };
        let dt = return_field.data_type();
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(dt)));
        }
        if is_empty_or_any_all_null(number_rows, std::slice::from_ref(first_arg)) {
            return if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
                Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(dt)?))
            } else {
                Ok(ColumnarValue::Array(new_null_array(dt, number_rows)))
            };
        }

        let struct_array = to_struct_array(first_arg)?;
        let result = spark_to_xml_inner(&struct_array, &options)?;
        if matches!(first_arg, ColumnarValue::Scalar(_)) {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn spark_to_xml_inner(array: &StructArray, options: &ToXmlOptions) -> Result<ArrayRef> {
    let mut builder = StringBuilder::with_capacity(array.len(), 0);
    // One reused buffer across rows: `clear()` keeps its capacity, so the row
    // strings are not re-allocated per row and are copied into the Arrow buffer
    // exactly once.
    let mut buf = Writer::new(Vec::with_capacity(256));

    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            buf.get_mut().clear();
            write_struct(
                &mut buf,
                array,
                row,
                array.fields(),
                &options.row_tag,
                0,
                options,
            )?;
            if options.indent.is_empty() {
                buf.get_mut().push(b'\n');
            }
            // Strip the initial indentation newline from the root element.
            let xml = std::str::from_utf8(buf.get_ref())
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            builder.append_value(xml.strip_prefix('\n').unwrap_or(xml));
        }
    }

    Ok(Arc::new(builder.finish()))
}

fn push_indent(buf: &mut Writer<Vec<u8>>, depth: usize, options: &ToXmlOptions) {
    if !options.indent.is_empty() {
        buf.get_mut().push(b'\n');
        for _ in 0..depth {
            buf.get_mut().extend_from_slice(options.indent.as_bytes());
        }
    }
}

fn check_name(name: &str, options: &ToXmlOptions) -> Result<()> {
    if options.validate_name {
        if name.contains(':') {
            return exec_err!("Illegal name character ':' in XML name '{name}'");
        }
        super::reader::validate_name(name)
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
    }
    Ok(())
}

/// Serializes a struct as `<tag …attrs…>…children…</tag>`, matching Spark
/// `StaxXmlGenerator`. Uses a leading-newline convention: every element/array/map
/// child prefixes its own `\n` plus indentation, so no trailing newline is ever
/// appended. Attributes go on the open tag. The `valueTag` field becomes inline
/// text right after `>`. Remaining fields become child elements.
fn write_struct(
    buf: &mut Writer<Vec<u8>>,
    array: &StructArray,
    row: usize,
    fields: &Fields,
    tag: &str,
    depth: usize,
    options: &ToXmlOptions,
) -> Result<()> {
    push_indent(buf, depth, options);
    check_name(tag, options)?;
    let mut start = BytesStart::new(tag);

    // First pass: attributes go on the open tag.
    for (col, field) in array.columns().iter().zip(fields.iter()) {
        if !options.is_attribute(field.name()) {
            continue;
        }
        let attr_name = options.strip_prefix(field.name());
        match resolve_encoded_cell(col.as_ref(), row)? {
            None => {
                if let Some(ref nv) = options.null_value {
                    check_name(attr_name, options)?;
                    start.push_attribute(Attribute {
                        key: QName(attr_name),
                        value: Cow::Owned(escape_attr(nv)),
                    });
                }
            }
            Some((leaf_arr, leaf_row)) => {
                check_name(attr_name, options)?;
                let value = format_field_to_xml(leaf_arr, leaf_row, options)?;
                start.push_attribute(Attribute {
                    key: QName(attr_name),
                    value: Cow::Owned(escape_attr(&value)),
                });
            }
        }
    }

    // Second pass: the valueTag field becomes inline text, the rest child elements.
    let mut value_text: Option<String> = None;
    let mut children = Writer::new(Vec::new());
    for (col, field) in array.columns().iter().zip(fields.iter()) {
        if options.is_attribute(field.name()) {
            continue;
        }
        if field.name() == options.value_tag.as_str() {
            match resolve_encoded_cell(col.as_ref(), row)? {
                None => {
                    if let Some(ref nv) = options.null_value {
                        value_text = Some(escape_text(nv));
                    }
                }
                Some((leaf_arr, leaf_row)) => {
                    value_text = Some(escape_text(&format_field_to_xml(
                        leaf_arr, leaf_row, options,
                    )?));
                }
            }
        } else {
            write_field(
                &mut children,
                col.as_ref(),
                row,
                field.name(),
                depth + 1,
                options,
            )?;
        }
    }

    let has_text = value_text.is_some();
    let has_children = !children.get_ref().is_empty();
    if !has_text && !has_children {
        buf.write_event(Event::Empty(start))?;
    } else {
        buf.write_event(Event::Start(start))?;
        if let Some(text) = value_text {
            buf.write_event(Event::Text(BytesText::from_escaped(text)))?;
        }
        buf.get_mut().extend_from_slice(children.get_ref());
        if has_children {
            push_indent(buf, depth, options);
        }
        buf.write_event(Event::End(BytesEnd::new(tag)))?;
    }

    Ok(())
}

fn extract_list_slice(col: &dyn Array, row: usize, field_name: &str) -> Result<ArrayRef> {
    if let Some(list) = col.as_any().downcast_ref::<ListArray>() {
        Ok(list.value(row))
    } else if let Some(list) = col.as_any().downcast_ref::<LargeListArray>() {
        Ok(list.value(row))
    } else {
        exec_err!("to_xml: expected ListArray for field '{field_name}'")
    }
}

fn write_field(
    buf: &mut Writer<Vec<u8>>,
    col: &dyn Array,
    row: usize,
    name: &str,
    depth: usize,
    options: &ToXmlOptions,
) -> Result<()> {
    let Some((leaf_arr, leaf_row)) = resolve_encoded_cell(col, row)? else {
        if let Some(ref nv) = options.null_value {
            push_indent(buf, depth, options);
            push_element(buf, name, &escape_text(nv), options)?;
        }
        return Ok(());
    };

    match leaf_arr.data_type() {
        DataType::Struct(child_fields) => {
            let child = leaf_arr
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "to_xml: expected StructArray for field '{name}'"
                    ))
                })?;
            write_struct(buf, child, leaf_row, child_fields, name, depth, options)
        }
        DataType::List(_) | DataType::LargeList(_) => {
            write_array(buf, leaf_arr, leaf_row, name, depth, options)
        }
        DataType::Map(_, _) => write_map(buf, leaf_arr, leaf_row, name, depth, options),
        _ => {
            let text = format_field_to_xml(leaf_arr, leaf_row, options)?;
            push_indent(buf, depth, options);
            push_element(buf, name, &escape_text(&text), options)
        }
    }
}

/// Serializes an array field. Spark repeats the field tag once per element for
/// primitives (`<f>1</f><f>2</f>`) and structs, with no `item` wrapper. Only a
/// nested array wraps its inner elements, which then use `arrayElementName`.
fn write_array(
    buf: &mut Writer<Vec<u8>>,
    col: &dyn Array,
    row: usize,
    field_name: &str,
    depth: usize,
    options: &ToXmlOptions,
) -> Result<()> {
    let values = extract_list_slice(col, row, field_name)?;

    for item_idx in 0..values.len() {
        let Some((elem_arr, elem_row)) = resolve_encoded_cell(values.as_ref(), item_idx)? else {
            if let Some(ref nv) = options.null_value {
                push_indent(buf, depth, options);
                push_element(buf, field_name, &escape_text(nv), options)?;
            }
            continue;
        };
        match elem_arr.data_type() {
            DataType::Struct(child_fields) => {
                let child = elem_arr
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "to_xml: expected StructArray inside list '{field_name}'"
                        ))
                    })?;
                write_struct(
                    buf,
                    child,
                    elem_row,
                    child_fields,
                    field_name,
                    depth,
                    options,
                )?;
            }
            DataType::List(_) | DataType::LargeList(_) => {
                push_indent(buf, depth, options);
                check_name(field_name, options)?;
                buf.write_event(Event::Start(BytesStart::new(field_name)))?;
                write_array(
                    buf,
                    elem_arr,
                    elem_row,
                    options.array_element_name.as_str(),
                    depth + 1,
                    options,
                )?;
                push_indent(buf, depth, options);
                buf.write_event(Event::End(BytesEnd::new(field_name)))?;
            }
            _ => {
                let text = format_field_to_xml(elem_arr, elem_row, options)?;
                push_indent(buf, depth, options);
                push_element(buf, field_name, &escape_text(&text), options)?;
            }
        }
    }

    Ok(())
}

fn write_map(
    buf: &mut Writer<Vec<u8>>,
    col: &dyn Array,
    row: usize,
    field_name: &str,
    depth: usize,
    options: &ToXmlOptions,
) -> Result<()> {
    let map_array = col.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "to_xml: expected MapArray for field '{field_name}'"
        ))
    })?;

    let entries = map_array.value(row);
    let num_entries = entries.len();
    let keys = entries
        .column_by_name(SAIL_MAP_KEY_FIELD_NAME)
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "to_xml: map field '{field_name}' missing key column"
            ))
        })?;
    let values = entries
        .column_by_name(SAIL_MAP_VALUE_FIELD_NAME)
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "to_xml: map field '{field_name}' missing value column"
            ))
        })?;

    let key_acc = StringArgAccessor::try_from_array(keys).map_err(|_| {
        exec_datafusion_err!(
            "to_xml: map keys must be strings to be valid XML tag names, got {:?}",
            keys.data_type()
        )
    })?;
    let mut inner = Writer::new(Vec::new());
    for i in 0..num_entries {
        let Some(key) = key_acc.value_at(i) else {
            return exec_err!(
                "to_xml: map field '{field_name}' has a null key, \
                 which cannot be used as an XML tag name"
            );
        };
        write_map_entry(&mut inner, values.as_ref(), i, key, depth + 1, options)?;
    }

    push_indent(buf, depth, options);
    check_name(field_name, options)?;
    let start = BytesStart::new(field_name);
    if inner.get_ref().is_empty() {
        buf.write_event(Event::Empty(start))?;
    } else {
        buf.write_event(Event::Start(start))?;
        buf.get_mut().extend_from_slice(inner.get_ref());
        push_indent(buf, depth, options);
        buf.write_event(Event::End(BytesEnd::new(field_name)))?;
    }

    Ok(())
}

/// Renders a single map value under tag `key`, prefixing its own newline plus
/// indentation. A list value repeats `key` once per element (like a top-level
/// primitive array).
fn write_map_entry(
    buf: &mut Writer<Vec<u8>>,
    values: &dyn Array,
    i: usize,
    key: &str,
    depth: usize,
    options: &ToXmlOptions,
) -> Result<()> {
    let Some((leaf_arr, leaf_row)) = resolve_encoded_cell(values, i)? else {
        if let Some(ref nv) = options.null_value {
            push_indent(buf, depth, options);
            push_element(buf, key, &escape_text(nv), options)?;
        }
        return Ok(());
    };

    match leaf_arr.data_type() {
        DataType::Struct(child_fields) => {
            let child = leaf_arr
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "to_xml: expected StructArray for map value '{key}'"
                    ))
                })?;
            write_struct(buf, child, leaf_row, child_fields, key, depth, options)?;
        }
        DataType::List(_) | DataType::LargeList(_) => {
            let array_values = extract_list_slice(leaf_arr, leaf_row, key)?;
            for elem_idx in 0..array_values.len() {
                let Some((elem_arr, elem_row)) =
                    resolve_encoded_cell(array_values.as_ref(), elem_idx)?
                else {
                    if let Some(ref nv) = options.null_value {
                        push_indent(buf, depth, options);
                        push_element(buf, key, &escape_text(nv), options)?;
                    }
                    continue;
                };
                if let DataType::Struct(child_fields) = elem_arr.data_type() {
                    let child =
                        elem_arr
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(format!(
                                    "to_xml: expected StructArray in map array value '{key}'"
                                ))
                            })?;
                    write_struct(buf, child, elem_row, child_fields, key, depth, options)?;
                } else {
                    let text = format_field_to_xml(elem_arr, elem_row, options)?;
                    push_indent(buf, depth, options);
                    push_element(buf, key, &escape_text(&text), options)?;
                }
            }
        }
        _ => {
            let text = format_field_to_xml(leaf_arr, leaf_row, options)?;
            push_indent(buf, depth, options);
            push_element(buf, key, &escape_text(&text), options)?;
        }
    }

    Ok(())
}

fn format_field_to_xml(
    array: &dyn Array,
    row_idx: usize,
    options: &ToXmlOptions,
) -> Result<String> {
    if let Some(formatted) = format_temporal_value(array, row_idx, &options.temporal)? {
        return Ok(formatted);
    }
    match array.data_type() {
        DataType::Decimal128(p, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal128Type>()
                .ok_or_else(|| exec_datafusion_err!("Expected Decimal128Array"))?;
            let &raw = arr
                .values()
                .get(row_idx)
                .ok_or_else(|| exec_datafusion_err!("Decimal128 index {row_idx} out of bounds"))?;
            Ok(Decimal128Type::format_decimal(raw, *p, *scale))
        }
        _ => {
            let scalar = ScalarValue::try_from_array(array, row_idx)?;
            scalar_to_display_string(&scalar)
        }
    }
}

fn scalar_to_display_string(scalar: &ScalarValue) -> Result<String> {
    match scalar {
        ScalarValue::Boolean(Some(v)) => Ok(v.to_string()),
        ScalarValue::Int8(Some(v)) => Ok(v.to_string()),
        ScalarValue::Int16(Some(v)) => Ok(v.to_string()),
        ScalarValue::Int32(Some(v)) => Ok(v.to_string()),
        ScalarValue::Int64(Some(v)) => Ok(v.to_string()),
        ScalarValue::UInt8(Some(v)) => Ok(v.to_string()),
        ScalarValue::UInt16(Some(v)) => Ok(v.to_string()),
        ScalarValue::UInt32(Some(v)) => Ok(v.to_string()),
        ScalarValue::UInt64(Some(v)) => Ok(v.to_string()),
        ScalarValue::Float32(Some(v)) => Ok(format_single(*v)),
        ScalarValue::Float64(Some(v)) => Ok(format_double(*v)),
        ScalarValue::Utf8(Some(v))
        | ScalarValue::LargeUtf8(Some(v))
        | ScalarValue::Utf8View(Some(v)) => Ok(v.clone()),
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => Ok(format_binary(v)),
        sv if sv.is_null() => exec_err!("to_xml: scalar_to_display_string called on null: {sv:?}"),
        _ => exec_err!("to_xml: unsupported scalar type for XML serialization: {scalar:?}"),
    }
}

/// Spark renders binary as space-separated uppercase hex bytes in brackets,
/// e.g. `X'48656C6C6F'` becomes `[48 65 6C 6C 6F]` and empty binary becomes `[]`.
fn format_binary(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut output = String::with_capacity(value.len().saturating_mul(3).saturating_add(2));
    output.push('[');
    for (i, &byte) in value.iter().enumerate() {
        if i > 0 {
            output.push(' ');
        }
        output.push(HEX[usize::from(byte >> 4)] as char);
        output.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    output.push(']');
    output
}

/// Match the StAX escaping rules, including XML line-ending preservation and
/// the forbidden CDATA terminator in ordinary text.
/// StAX uses hexadecimal whitespace references.
fn escape_text(s: &str) -> String {
    quick_xml::escape::minimal_escape(s)
        .replace("]]>", "]]&gt;")
        .replace("&#13;", "&#xd;")
}

fn escape_attr(s: &str) -> String {
    quick_xml::escape::minimal_escape(s)
        .replace('"', "&quot;")
        .replace("&#13;", "&#xd;")
        .replace('\n', "&#xa;")
        .replace('\t', "&#x9;")
}

fn push_element(
    buf: &mut Writer<Vec<u8>>,
    name: &str,
    content: &str,
    options: &ToXmlOptions,
) -> Result<()> {
    check_name(name, options)?;
    buf.write_event(Event::Start(BytesStart::new(name)))?;
    buf.write_event(Event::Text(BytesText::from_escaped(content)))?;
    buf.write_event(Event::End(BytesEnd::new(name)))?;
    Ok(())
}

fn to_struct_array(col: &ColumnarValue) -> Result<StructArray> {
    let array = match col {
        ColumnarValue::Array(arr) => unpack_array_if_encoded(arr)?,
        ColumnarValue::Scalar(s) => unpack_array_if_encoded(&s.to_array()?)?,
    };
    array
        .as_any()
        .downcast_ref::<StructArray>()
        .cloned()
        .ok_or_else(|| {
            DataFusionError::Internal("to_xml: expected StructArray as first argument".to_string())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_escape_text() {
        // Spark escapes only `&` and `<`. `>` stays literal.
        assert_eq!(escape_text("a & b < c > d"), "a &amp; b &lt; c > d");
        assert_eq!(escape_text("clean"), "clean");
    }

    #[test]
    fn test_escape_attr() {
        // Spark escapes `&`, `<` and `"` in attributes. `>` and `'` stay literal.
        assert_eq!(escape_attr(r#"say "hi""#), "say &quot;hi&quot;");
        assert_eq!(escape_attr("it's > that"), "it's > that");
    }

    #[test]
    fn test_format_binary() {
        assert_eq!(
            format_binary(&[0x48, 0x65, 0x6C, 0x6C, 0x6F]),
            "[48 65 6C 6C 6F]"
        );
        assert_eq!(format_binary(&[]), "[]");
        assert_eq!(format_binary(&[0x00, 0xFF]), "[00 FF]");
    }

    #[test]
    fn test_format_decimal128() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(format_decimal128(25, 1), "2.5");
        assert_eq!(format_decimal128(-99, 2), "-0.99");
        assert_eq!(format_decimal128(100, 2), "1.00");
        assert_eq!(format_decimal128(0, 2), "0.00");
        assert_eq!(format_decimal128(999999, 2), "9999.99");
        assert_eq!(format_decimal128(42, 0), "42");
        Ok(())
    }

    #[test]
    fn test_format_double() {
        // Values pinned against Java `Double.toString` (Spark JVM ground truth).
        assert_eq!(format_double(f64::NAN), "NaN");
        assert_eq!(format_double(f64::INFINITY), "Infinity");
        assert_eq!(format_double(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(format_double(0.0), "0.0");
        assert_eq!(format_double(-0.0), "-0.0");
        assert_eq!(format_double(1.0), "1.0");
        assert_eq!(format_double(100.0), "100.0");
        assert_eq!(format_double(2.71), "2.71");
        assert_eq!(format_double(-123.456), "-123.456");
        assert_eq!(format_double(0.001), "0.001");
        assert_eq!(format_double(0.0009), "9.0E-4");
        assert_eq!(format_double(0.0001), "1.0E-4");
        assert_eq!(format_double(9999999.0), "9999999.0");
        assert_eq!(format_double(10000000.0), "1.0E7");
        assert_eq!(format_double(12345678.0), "1.2345678E7");
        assert_eq!(format_double(1e20), "1.0E20");
        assert_eq!(format_double(1e-7), "1.0E-7");
        assert_eq!(format_double(1e308), "1.0E308");
        assert_eq!(format_double(123456789012345.0), "1.23456789012345E14");
    }

    #[test]
    fn test_format_single() {
        assert_eq!(format_single(f32::NAN), "NaN");
        assert_eq!(format_single(f32::INFINITY), "Infinity");
        assert_eq!(format_single(1.0), "1.0");
        assert_eq!(format_single(0.1), "0.1");
        assert_eq!(format_single(123.456), "123.456");
        assert_eq!(format_single(10000000.0), "1.0E7");
    }

    fn format_decimal128(value: i128, scale: i8) -> String {
        Decimal128Type::format_decimal(value, 38, scale)
    }
}
