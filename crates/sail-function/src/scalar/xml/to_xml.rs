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

use crate::scalar::datetime::utils::common::{StringArgAccessor, unpack_array_if_encoded};
use crate::scalar::utils::structured::{
    NullEntryPolicy, PinnedTimeZone, ResolvedWriteTemporalOptions, StructuredOptionsMap,
    StructuredTemporalOptions, coerce_string_options_map, resolve_encoded_cell,
    short_circuit_first_arg_empty_or_null, write_primitive_cell_display, write_temporal_value,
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
    fn trim_attr_prefix<'a>(&self, name: &'a str) -> &'a str {
        name.trim_prefix(self.attribute_prefix.as_str())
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
            builder.append_value(xml.trim_prefix('\n'));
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
        let attr_name = state.options.trim_attr_prefix(field.name());
        match resolve_encoded_cell(col.as_ref(), row)? {
            None => {
                if let Some(ref nv) = state.options.null_value {
                    check_name(attr_name, &state.options)?;
                    start.push_attribute(Attribute {
                        key: QName(attr_name),
                        value: escape_attr(nv),
                    });
                }
            }
            Some((leaf_arr, leaf_row)) => {
                check_name(attr_name, &state.options)?;
                state.cell_buf.clear();
                write_leaf_to_xml(
                    leaf_arr,
                    leaf_row,
                    &mut state.options.temporal,
                    &mut state.cell_buf,
                )?;
                start.push_attribute(Attribute {
                    key: QName(attr_name),
                    value: escape_attr(&state.cell_buf),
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
                        value_text = Some(escape_text(nv).into_owned());
                    }
                }
                Some((leaf_arr, leaf_row)) => {
                    state.cell_buf.clear();
                    write_leaf_to_xml(
                        leaf_arr,
                        leaf_row,
                        &mut state.options.temporal,
                        &mut state.cell_buf,
                    )?;
                    value_text = Some(escape_text(&state.cell_buf).into_owned());
                }
            }
        } else {
            write_field(
                &mut children,
                col.as_ref(),
                row,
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
    match col.data_type() {
        DataType::List(f) => {
            let list = col.as_list_opt::<i32>().ok_or_else(|| {
                exec_datafusion_err!("to_xml: expected ListArray for field '{field_name}'")
            })?;
            Ok((list.value(row), Some(f.as_ref())))
        }
        DataType::LargeList(f) => {
            let list = col.as_list_opt::<i64>().ok_or_else(|| {
                exec_datafusion_err!("to_xml: expected LargeListArray for field '{field_name}'")
            })?;
            Ok((list.value(row), Some(f.as_ref())))
        }
        DataType::FixedSizeList(f, _) => {
            let list = col.as_fixed_size_list_opt().ok_or_else(|| {
                exec_datafusion_err!("to_xml: expected FixedSizeListArray for field '{field_name}'")
            })?;
            Ok((list.value(row), Some(f.as_ref())))
        }
        DataType::ListView(f) => {
            let list = col.as_list_view_opt::<i32>().ok_or_else(|| {
                exec_datafusion_err!("to_xml: expected ListViewArray for field '{field_name}'")
            })?;
            Ok((list.value(row), Some(f.as_ref())))
        }
        DataType::LargeListView(f) => {
            let list = col.as_list_view_opt::<i64>().ok_or_else(|| {
                exec_datafusion_err!("to_xml: expected LargeListViewArray for field '{field_name}'")
            })?;
            Ok((list.value(row), Some(f.as_ref())))
        }
        _ => exec_err!("to_xml: expected ListArray for field '{field_name}'"),
    }
}

fn write_field(
    buf: &mut Writer<Vec<u8>>,
    col: &dyn Array,
    row: usize,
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
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => write_array(buf, leaf_arr, leaf_row, name, depth, state),
        DataType::Map(_, _) => write_map(buf, leaf_arr, leaf_row, name, depth, state),
        _ => {
            state.cell_buf.clear();
            write_leaf_to_xml(
                leaf_arr,
                leaf_row,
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
    let (values, _elem_field) = extract_list_slice(col, row, field_name)?;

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
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_) => {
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
        write_field(&mut inner, values.as_ref(), i, key, depth + 1, state)?;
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
    temporal: &mut ResolvedWriteTemporalOptions,
    out: &mut String,
) -> Result<()> {
    if write_temporal_value(array, row_idx, temporal, out)?
        || write_primitive_cell_display(array, row_idx, out)?
    {
        return Ok(());
    }
    exec_err!(
        "to_xml: unsupported data type for XML serialization: {}",
        array.data_type()
    )
}

fn replace_cow<'a>(mut cow: Cow<'a, str>, from: &str, to: &str) -> Cow<'a, str> {
    if cow.contains(from) {
        cow = Cow::Owned(cow.replace(from, to));
    }
    cow
}

/// Match the StAX escaping rules, including XML line-ending preservation and
/// the forbidden CDATA terminator in ordinary text.
/// StAX uses hexadecimal whitespace references.
fn escape_text(s: &str) -> Cow<'_, str> {
    let cow = quick_xml::escape::minimal_escape(s);
    let cow = replace_cow(cow, "]]>", "]]&gt;");
    replace_cow(cow, "&#13;", "&#xd;")
}

fn escape_attr(s: &str) -> Cow<'_, str> {
    let cow = quick_xml::escape::minimal_escape(s);
    let cow = replace_cow(cow, "\"", "&quot;");
    let cow = replace_cow(cow, "&#13;", "&#xd;");
    let cow = replace_cow(cow, "\n", "&#xa;");
    replace_cow(cow, "\t", "&#x9;")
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

#[cfg(test)]
mod tests {
    use sail_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};
    use sail_common_datafusion::formatter::write_hex_bytes;

    use super::*;

    fn format_binary(bytes: &[u8]) -> String {
        let mut out = String::new();
        write_hex_bytes(bytes, &mut out);
        out
    }

    #[test]
    fn test_escape_text() {
        assert_eq!(escape_text("a & b < c > d"), "a &amp; b &lt; c > d");
        assert_eq!(escape_text("clean"), "clean");
    }

    #[test]
    fn test_escape_attr() {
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
    fn test_format_decimal128() {
        assert_eq!(Decimal128Type::format_decimal(25, 10, 1), "2.5");
        assert_eq!(Decimal128Type::format_decimal(-99, 10, 2), "-0.99");
        assert_eq!(Decimal128Type::format_decimal(100, 10, 2), "1.00");
        assert_eq!(Decimal128Type::format_decimal(0, 10, 2), "0.00");
        assert_eq!(Decimal128Type::format_decimal(999999, 10, 2), "9999.99");
        assert_eq!(Decimal128Type::format_decimal(42, 10, 0), "42");
    }

    #[test]
    fn test_format_double() {
        assert_eq!(spark_f64_to_string(f64::NAN), "NaN");
        assert_eq!(spark_f64_to_string(f64::INFINITY), "Infinity");
        assert_eq!(spark_f64_to_string(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(spark_f64_to_string(0.0), "0.0");
        assert_eq!(spark_f64_to_string(-0.0), "-0.0");
        assert_eq!(spark_f64_to_string(1.0), "1.0");
        assert_eq!(spark_f64_to_string(100.0), "100.0");
        assert_eq!(spark_f64_to_string(2.71), "2.71");
        assert_eq!(spark_f64_to_string(-123.456), "-123.456");
        assert_eq!(spark_f64_to_string(0.001), "0.001");
        assert_eq!(spark_f64_to_string(0.0009), "9.0E-4");
        assert_eq!(spark_f64_to_string(0.0001), "1.0E-4");
        assert_eq!(spark_f64_to_string(9999999.0), "9999999.0");
        assert_eq!(spark_f64_to_string(10000000.0), "1.0E7");
        assert_eq!(spark_f64_to_string(12345678.0), "1.2345678E7");
        assert_eq!(spark_f64_to_string(1e20), "1.0E20");
        assert_eq!(spark_f64_to_string(1e-7), "1.0E-7");
        assert_eq!(spark_f64_to_string(1e308), "1.0E308");
        assert_eq!(
            spark_f64_to_string(123456789012345.0),
            "1.23456789012345E14"
        );
    }

    #[test]
    fn test_format_single() {
        assert_eq!(spark_f32_to_string(f32::NAN), "NaN");
        assert_eq!(spark_f32_to_string(f32::INFINITY), "Infinity");
        assert_eq!(spark_f32_to_string(1.0), "1.0");
        assert_eq!(spark_f32_to_string(0.1), "0.1");
        assert_eq!(spark_f32_to_string(123.456), "123.456");
        assert_eq!(spark_f32_to_string(10000000.0), "1.0E7");
    }
}
