// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt::Write as _;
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
use sail_common::spec::{
    SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME, SparkIntervalMetadata,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::display::{
    spark_f32_to_string as format_single, spark_f64_to_string as format_double,
};
use sail_common_datafusion::formatter::{write_hex_bytes, write_interval_cell};

use crate::scalar::datetime::utils::common::{StringArgAccessor, unpack_array_if_encoded};
use crate::scalar::datetime::utils::structured::{
    NullEntryPolicy, PinnedTimeZone, ResolvedWriteTemporalOptions, StructuredOptionsMap,
    StructuredTemporalOptions, coerce_string_options_map, interval_metadata_for_field,
    resolve_encoded_cell, short_circuit_first_arg_empty_or_null, write_temporal_value,
};

/// Spark-compatible `to_xml` UDF. Serializes a StructArray into XML strings.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToXml {
    session_timezone: PinnedTimeZone,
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
    temporal: ResolvedWriteTemporalOptions,
}

struct XmlWriteState {
    options: ToXmlOptions,
    cell_buf: String,
}

impl ToXmlOptions {
    const ROW_TAG_OPTION: &'static str = "rowTag";
    const ROW_TAG_DEFAULT: &'static str = "ROW";
    const ARRAY_ELEMENT_NAME_OPTION: &'static str = "arrayElementName";
    const ARRAY_ELEMENT_NAME_DEFAULT: &'static str = "item";
    const ATTRIBUTE_PREFIX_OPTION: &'static str = "attributePrefix";
    const ATTRIBUTE_PREFIX_DEFAULT: &'static str = "_";
    const VALUE_TAG_OPTION: &'static str = "valueTag";
    const VALUE_TAG_DEFAULT: &'static str = "_VALUE";
    const NULL_VALUE_OPTION: &'static str = "nullValue";

    fn from_options_map(
        options_map: &StructuredOptionsMap,
        session_timezone: &PinnedTimeZone,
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

        let validate_name = options_map.get_bool("validateName", true)?;
        let temporal = StructuredTemporalOptions::from_options_map(
            session_timezone,
            config,
            options_map,
            true,
        )?
        .into_write_options()?;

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
            session_timezone: PinnedTimeZone::new(session_timezone),
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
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
                let second_coerced = coerce_string_options_map(second, self.name())?;
                Ok(vec![first_leaf, second_coerced])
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
        let dt = return_field.data_type();
        if let Some(short) = short_circuit_first_arg_empty_or_null(&args, dt, number_rows)? {
            return Ok(short);
        }
        let Some(first_arg) = args.first() else {
            return exec_err!("`to_xml` requires 1 or 2 arguments, got 0");
        };

        let options_map = match args.get(1) {
            Some(opts_col) => StructuredOptionsMap::parse_columnar(
                opts_col,
                NullEntryPolicy::IgnoreNullKeysAllowNullValues,
                Self::TO_XML_NAME,
            )?,
            None => StructuredOptionsMap::default(),
        };
        let options = ToXmlOptions::from_options_map(
            &options_map,
            &self.session_timezone,
            config_options.as_ref(),
        )?;

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let struct_array = to_struct_array(first_arg, if all_scalars { 1 } else { number_rows })?;
        let mut state = XmlWriteState {
            options,
            cell_buf: String::with_capacity(64),
        };
        let result = serialize_struct_array_to_xml(&struct_array, &mut state)?;
        if all_scalars {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn serialize_struct_array_to_xml(
    array: &StructArray,
    state: &mut XmlWriteState,
) -> Result<ArrayRef> {
    let mut builder = StringBuilder::with_capacity(array.len(), 0);
    // One reused buffer across rows: `clear()` keeps its capacity, so the row
    // strings are not re-allocated per row and are copied into the Arrow buffer
    // exactly once.
    let mut buf = Writer::new(Vec::with_capacity(256));
    let row_tag = state.options.row_tag.clone();

    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            buf.get_mut().clear();
            write_struct(&mut buf, array, row, array.fields(), &row_tag, 0, state)?;
            if state.options.indent.is_empty() {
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
    state: &mut XmlWriteState,
) -> Result<()> {
    push_indent(buf, depth, &state.options);
    check_name(tag, &state.options)?;
    let mut start = BytesStart::new(tag);

    // First pass: attributes go on the open tag.
    for (col, field) in array.columns().iter().zip(fields.iter()) {
        if !state.options.is_attribute(field.name()) {
            continue;
        }
        let attr_name = state.options.strip_prefix(field.name());
        match resolve_encoded_cell(col.as_ref(), row)? {
            None => {
                if let Some(ref nv) = state.options.null_value {
                    check_name(attr_name, &state.options)?;
                    start.push_attribute(Attribute {
                        key: QName(attr_name),
                        value: Cow::Owned(escape_attr(nv)),
                    });
                }
            }
            Some((leaf_arr, leaf_row)) => {
                check_name(attr_name, &state.options)?;
                let qualifier = interval_metadata_for_field(Some(field.as_ref()))?;
                state.cell_buf.clear();
                write_leaf_to_xml(
                    leaf_arr,
                    leaf_row,
                    qualifier,
                    &mut state.options.temporal,
                    &mut state.cell_buf,
                )?;
                start.push_attribute(Attribute {
                    key: QName(attr_name),
                    value: Cow::Owned(escape_attr(&state.cell_buf)),
                });
            }
        }
    }

    // Second pass: the valueTag field becomes inline text, the rest child elements.
    let mut value_text: Option<String> = None;
    let mut children = Writer::new(Vec::new());
    for (col, field) in array.columns().iter().zip(fields.iter()) {
        if state.options.is_attribute(field.name()) {
            continue;
        }
        if field.name() == state.options.value_tag.as_str() {
            match resolve_encoded_cell(col.as_ref(), row)? {
                None => {
                    if let Some(ref nv) = state.options.null_value {
                        value_text = Some(escape_text(nv));
                    }
                }
                Some((leaf_arr, leaf_row)) => {
                    let qualifier = interval_metadata_for_field(Some(field.as_ref()))?;
                    state.cell_buf.clear();
                    write_leaf_to_xml(
                        leaf_arr,
                        leaf_row,
                        qualifier,
                        &mut state.options.temporal,
                        &mut state.cell_buf,
                    )?;
                    value_text = Some(escape_text(&state.cell_buf));
                }
            }
        } else {
            write_field(
                &mut children,
                col.as_ref(),
                row,
                Some(field.as_ref()),
                field.name(),
                depth + 1,
                state,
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
            push_indent(buf, depth, &state.options);
        }
        buf.write_event(Event::End(BytesEnd::new(tag)))?;
    }

    Ok(())
}

fn extract_list_slice<'a>(
    col: &'a dyn Array,
    row: usize,
    field_name: &str,
) -> Result<(ArrayRef, Option<&'a Field>)> {
    if let Some(list) = col.as_any().downcast_ref::<ListArray>() {
        let elem_field = match col.data_type() {
            DataType::List(f) => Some(f.as_ref()),
            _ => None,
        };
        Ok((list.value(row), elem_field))
    } else if let Some(list) = col.as_any().downcast_ref::<LargeListArray>() {
        let elem_field = match col.data_type() {
            DataType::LargeList(f) => Some(f.as_ref()),
            _ => None,
        };
        Ok((list.value(row), elem_field))
    } else {
        exec_err!("to_xml: expected ListArray for field '{field_name}'")
    }
}

fn write_field(
    buf: &mut Writer<Vec<u8>>,
    col: &dyn Array,
    row: usize,
    field: Option<&Field>,
    name: &str,
    depth: usize,
    state: &mut XmlWriteState,
) -> Result<()> {
    let Some((leaf_arr, leaf_row)) = resolve_encoded_cell(col, row)? else {
        if let Some(ref nv) = state.options.null_value {
            push_indent(buf, depth, &state.options);
            push_element(buf, name, &escape_text(nv), &state.options)?;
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
            write_struct(buf, child, leaf_row, child_fields, name, depth, state)
        }
        DataType::List(_) | DataType::LargeList(_) => {
            write_array(buf, leaf_arr, leaf_row, name, depth, state)
        }
        DataType::Map(_, _) => write_map(buf, leaf_arr, leaf_row, name, depth, state),
        _ => {
            let qualifier = interval_metadata_for_field(field)?;
            state.cell_buf.clear();
            write_leaf_to_xml(
                leaf_arr,
                leaf_row,
                qualifier,
                &mut state.options.temporal,
                &mut state.cell_buf,
            )?;
            push_indent(buf, depth, &state.options);
            push_element(buf, name, &escape_text(&state.cell_buf), &state.options)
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
    state: &mut XmlWriteState,
) -> Result<()> {
    let (values, elem_field) = extract_list_slice(col, row, field_name)?;
    let elem_qualifier = interval_metadata_for_field(elem_field)?;

    for item_idx in 0..values.len() {
        let Some((elem_arr, elem_row)) = resolve_encoded_cell(values.as_ref(), item_idx)? else {
            if let Some(ref nv) = state.options.null_value {
                push_indent(buf, depth, &state.options);
                push_element(buf, field_name, &escape_text(nv), &state.options)?;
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
                write_struct(buf, child, elem_row, child_fields, field_name, depth, state)?;
            }
            DataType::List(_) | DataType::LargeList(_) => {
                push_indent(buf, depth, &state.options);
                check_name(field_name, &state.options)?;
                buf.write_event(Event::Start(BytesStart::new(field_name)))?;
                let inner_name = state.options.array_element_name.clone();
                write_array(buf, elem_arr, elem_row, &inner_name, depth + 1, state)?;
                push_indent(buf, depth, &state.options);
                buf.write_event(Event::End(BytesEnd::new(field_name)))?;
            }
            _ => {
                state.cell_buf.clear();
                write_leaf_to_xml(
                    elem_arr,
                    elem_row,
                    elem_qualifier,
                    &mut state.options.temporal,
                    &mut state.cell_buf,
                )?;
                push_indent(buf, depth, &state.options);
                push_element(
                    buf,
                    field_name,
                    &escape_text(&state.cell_buf),
                    &state.options,
                )?;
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
    state: &mut XmlWriteState,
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
    let val_field = entries
        .fields()
        .find(SAIL_MAP_VALUE_FIELD_NAME)
        .map(|(_, f)| f.as_ref());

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
        write_field(
            &mut inner,
            values.as_ref(),
            i,
            val_field,
            key,
            depth + 1,
            state,
        )?;
    }

    push_indent(buf, depth, &state.options);
    check_name(field_name, &state.options)?;
    let start = BytesStart::new(field_name);
    if inner.get_ref().is_empty() {
        buf.write_event(Event::Empty(start))?;
    } else {
        buf.write_event(Event::Start(start))?;
        buf.get_mut().extend_from_slice(inner.get_ref());
        push_indent(buf, depth, &state.options);
        buf.write_event(Event::End(BytesEnd::new(field_name)))?;
    }

    Ok(())
}

fn write_leaf_to_xml(
    array: &dyn Array,
    row_idx: usize,
    qualifier: Option<SparkIntervalMetadata>,
    temporal: &mut ResolvedWriteTemporalOptions,
    out: &mut String,
) -> Result<()> {
    if write_temporal_value(array, row_idx, temporal, out)? {
        return Ok(());
    }
    if write_interval_cell(array, row_idx, qualifier, out)? {
        return Ok(());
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
            out.push_str(&Decimal128Type::format_decimal(raw, *p, *scale));
            Ok(())
        }
        _ => {
            let scalar = ScalarValue::try_from_array(array, row_idx)?;
            write_scalar_display(&scalar, out)
        }
    }
}

fn write_scalar_display(scalar: &ScalarValue, out: &mut String) -> Result<()> {
    match scalar {
        ScalarValue::Boolean(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::Int8(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::Int16(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::Int32(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::Int64(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::UInt8(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::UInt16(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::UInt32(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::UInt64(Some(v)) => {
            let _ = write!(out, "{v}");
            Ok(())
        }
        ScalarValue::Float32(Some(v)) => {
            out.push_str(&format_single(*v));
            Ok(())
        }
        ScalarValue::Float64(Some(v)) => {
            out.push_str(&format_double(*v));
            Ok(())
        }
        ScalarValue::Utf8(Some(v))
        | ScalarValue::LargeUtf8(Some(v))
        | ScalarValue::Utf8View(Some(v)) => {
            out.push_str(v);
            Ok(())
        }
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => {
            write_hex_bytes(v, out);
            Ok(())
        }
        sv if sv.is_null() => exec_err!("to_xml: write_scalar_display called on null: {sv:?}"),
        _ => exec_err!("to_xml: unsupported scalar type for XML serialization: {scalar:?}"),
    }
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

fn to_struct_array(col: &ColumnarValue, num_rows: usize) -> Result<StructArray> {
    let array = match col {
        ColumnarValue::Array(arr) => unpack_array_if_encoded(arr)?,
        ColumnarValue::Scalar(s) => unpack_array_if_encoded(&s.to_array_of_size(num_rows)?)?,
    };
    array
        .as_any()
        .downcast_ref::<StructArray>()
        .cloned()
        .ok_or_else(|| {
            DataFusionError::Internal("to_xml: expected StructArray as first argument".to_string())
        })
}
