// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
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
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::display::{
    spark_f32_to_string as format_single, spark_f64_to_string as format_double,
};

use crate::scalar::datetime::convert_tz::unpack_if_encoded;
use crate::scalar::datetime::utils::exec::StringColumnAccessor;
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::datetime::utils::structured::{
    DATE_FORMAT_DEFAULT, StructuredDateFormat, StructuredTimestampNtzFormat,
    WRITE_TIMESTAMP_LTZ_DEFAULT, WRITE_TIMESTAMP_NTZ_DEFAULT, extract_map_row0_entries,
    format_structured_date32_checked, format_structured_date64_checked,
    format_structured_interval_or_duration, format_structured_time32, format_structured_time64,
    format_structured_timestamp_ltz_with_span, format_structured_timestamp_ntz, is_logical_null,
    short_circuit_empty_or_null_first_arg,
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
    timestamp_ltz_format: DateTimeFormat,
    timestamp_ntz_format: StructuredTimestampNtzFormat,
    date_format: StructuredDateFormat,
    time_format: Option<DateTimeFormat>,
    timezone_id: String,
    timezone: SparkTimeZone,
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
    pub const TIMESTAMP_FORMAT_OPTION: &'static str = "timestampFormat";
    pub const TIMESTAMP_NTZ_FORMAT_OPTION: &'static str = "timestampNTZFormat";
    pub const DATE_FORMAT_OPTION: &'static str = "dateFormat";
    pub const TIME_FORMAT_OPTION: &'static str = "timeFormat";

    fn try_default(session_timezone: &str) -> Result<Self> {
        let timezone =
            SparkTimeZone::parse(session_timezone).map_err(|e| exec_datafusion_err!("{e}"))?;
        Ok(Self {
            row_tag: Self::ROW_TAG_DEFAULT.to_string(),
            indent: "    ".to_string(),
            validate_name: true,
            array_element_name: Self::ARRAY_ELEMENT_NAME_DEFAULT.to_string(),
            attribute_prefix: Self::ATTRIBUTE_PREFIX_DEFAULT.to_string(),
            value_tag: Self::VALUE_TAG_DEFAULT.to_string(),
            null_value: None,
            timestamp_ltz_format: DateTimeFormat::for_formatting(WRITE_TIMESTAMP_LTZ_DEFAULT)?,
            timestamp_ntz_format: StructuredTimestampNtzFormat::for_formatting(
                WRITE_TIMESTAMP_NTZ_DEFAULT,
            )?,
            date_format: StructuredDateFormat::for_formatting(DATE_FORMAT_DEFAULT)?,
            time_format: None,
            timezone_id: session_timezone.to_string(),
            timezone,
        })
    }

    fn from_map(map: &MapArray, session_timezone: &str) -> Result<Self> {
        let mut options_map: BTreeMap<String, String> = BTreeMap::new();
        if let Some(entries) = extract_map_row0_entries(map)? {
            for (k, v) in entries {
                if let (Some(key), Some(val)) = (k, v) {
                    options_map.insert(key.to_ascii_lowercase(), val);
                }
            }
        }
        let find = |key: &str| options_map.get(&key.to_ascii_lowercase()).cloned();

        let row_tag =
            find(Self::ROW_TAG_OPTION).unwrap_or_else(|| Self::ROW_TAG_DEFAULT.to_string());
        if row_tag.is_empty() {
            return plan_err!("`rowTag` option must not be empty");
        }
        if row_tag.starts_with('<') || row_tag.ends_with('>') {
            return plan_err!("`rowTag` must not include angle brackets");
        }

        let attribute_prefix = find(Self::ATTRIBUTE_PREFIX_OPTION)
            .unwrap_or_else(|| Self::ATTRIBUTE_PREFIX_DEFAULT.to_string());
        if attribute_prefix.is_empty() {
            return plan_err!("`attributePrefix` must not be empty when writing XML");
        }

        let value_tag =
            find(Self::VALUE_TAG_OPTION).unwrap_or_else(|| Self::VALUE_TAG_DEFAULT.to_string());
        if value_tag.is_empty() {
            return plan_err!("`valueTag` must not be empty");
        }
        if value_tag == attribute_prefix {
            return plan_err!("`valueTag` and `attributePrefix` must not be equal");
        }

        let null_value = find(Self::NULL_VALUE_OPTION);
        let timezone_id = find("timeZone").unwrap_or_else(|| session_timezone.to_string());
        let timezone =
            SparkTimeZone::parse(&timezone_id).map_err(|e| exec_datafusion_err!("{e}"))?;

        let timestamp_ltz_format = DateTimeFormat::for_formatting(
            find(Self::TIMESTAMP_FORMAT_OPTION)
                .as_deref()
                .unwrap_or(WRITE_TIMESTAMP_LTZ_DEFAULT),
        )?;
        let timestamp_ntz_format = StructuredTimestampNtzFormat::for_formatting(
            find(Self::TIMESTAMP_NTZ_FORMAT_OPTION)
                .as_deref()
                .unwrap_or(WRITE_TIMESTAMP_NTZ_DEFAULT),
        )?;
        let date_format = StructuredDateFormat::for_formatting(
            find(Self::DATE_FORMAT_OPTION)
                .as_deref()
                .unwrap_or(DATE_FORMAT_DEFAULT),
        )?;
        let time_format = find(Self::TIME_FORMAT_OPTION)
            .as_deref()
            .map(DateTimeFormat::for_time_formatting)
            .transpose()?;

        Ok(Self {
            row_tag,
            indent: find("indent").unwrap_or_else(|| "    ".to_string()),
            validate_name: match find("validateName")
                .map(|s| s.to_ascii_lowercase())
                .as_deref()
            {
                None | Some("true") => true,
                Some("false") => false,
                _ => return plan_err!("`validateName` must be true or false"),
            },
            array_element_name: find(Self::ARRAY_ELEMENT_NAME_OPTION)
                .unwrap_or_else(|| Self::ARRAY_ELEMENT_NAME_DEFAULT.to_string()),
            attribute_prefix,
            value_tag,
            null_value,
            timestamp_ltz_format,
            timestamp_ntz_format,
            date_format,
            time_format,
            timezone_id,
            timezone,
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
            ..
        } = args;
        if !(1..=2).contains(&args.len()) {
            return exec_err!("`to_xml` requires 1 or 2 arguments, got {}", args.len());
        }
        if let Some(out) =
            short_circuit_empty_or_null_first_arg(&args, number_rows, return_field.data_type())?
        {
            return Ok(out);
        }
        let session_timezone = self.session_timezone.as_ref();
        let Some(first_arg) = args.first() else {
            return exec_err!("`to_xml` requires 1 or 2 arguments, got 0");
        };

        let options = if let Some(opts_col) = args.get(1) {
            match opts_col {
                ColumnarValue::Scalar(s) if s.is_null() => {
                    ToXmlOptions::try_default(session_timezone)?
                }
                ColumnarValue::Array(arr)
                    if unwrap_dictionary_and_ree(arr.data_type()).is_null() =>
                {
                    ToXmlOptions::try_default(session_timezone)?
                }
                _ => {
                    let map_array = to_map_array(opts_col)?;
                    if map_array.is_empty() || map_array.is_null(0) {
                        ToXmlOptions::try_default(session_timezone)?
                    } else {
                        ToXmlOptions::from_map(&map_array, session_timezone)?
                    }
                }
            }
        } else {
            ToXmlOptions::try_default(session_timezone)?
        };

        let struct_array = to_struct_array(first_arg)?;
        let result = spark_to_xml_inner(&struct_array, &options)?;
        Ok(ColumnarValue::Array(result))
    }
}

fn spark_to_xml_inner(array: &StructArray, options: &ToXmlOptions) -> Result<ArrayRef> {
    let mut builder = StringBuilder::with_capacity(array.len(), 0);
    // One reused buffer across rows: `clear()` keeps its capacity, so the row
    // strings are not re-allocated per row and are copied into the Arrow buffer
    // exactly once.
    let mut buf = Writer::new(Vec::with_capacity(256));
    let mut cached_span: Option<UtcSpan> = None;

    for row in 0..array.len() {
        if is_logical_null(array, row) {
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
                &mut cached_span,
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
    cached_span: &mut Option<UtcSpan>,
) -> Result<()> {
    push_indent(buf, depth, options);
    check_name(tag, options)?;
    let mut start = BytesStart::new(tag);

    // First pass: attributes go on the open tag.
    for (col_idx, field) in fields.iter().enumerate() {
        if !options.is_attribute(field.name()) {
            continue;
        }
        let col = array.column(col_idx);
        if is_logical_null(col.as_ref(), row) {
            if let Some(ref nv) = options.null_value {
                let attr_name = options.strip_prefix(field.name());
                check_name(attr_name, options)?;
                start.push_attribute(Attribute {
                    key: QName(attr_name),
                    value: Cow::Owned(escape_attr(nv)),
                });
            }
        } else {
            let attr_name = options.strip_prefix(field.name());
            check_name(attr_name, options)?;
            let value = format_field_to_xml(
                col,
                row,
                field.data_type(),
                Some(field.as_ref()),
                options,
                cached_span,
            )?;
            start.push_attribute(Attribute {
                key: QName(attr_name),
                value: Cow::Owned(escape_attr(&value)),
            });
        }
    }

    // Second pass: the valueTag field becomes inline text, the rest child elements.
    let mut value_text: Option<String> = None;
    let mut children = Writer::new(Vec::new());
    for (col_idx, field) in fields.iter().enumerate() {
        if options.is_attribute(field.name()) {
            continue;
        }
        let col = array.column(col_idx);
        if field.name() == options.value_tag.as_str() {
            if is_logical_null(col.as_ref(), row) {
                if let Some(ref nv) = options.null_value {
                    value_text = Some(escape_text(nv));
                }
            } else {
                value_text = Some(escape_text(&format_field_to_xml(
                    col,
                    row,
                    field.data_type(),
                    Some(field.as_ref()),
                    options,
                    cached_span,
                )?));
            }
        } else {
            write_field(
                &mut children,
                col,
                row,
                field,
                depth + 1,
                options,
                cached_span,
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

fn extract_list_slice(col: &ArrayRef, row: usize, field_name: &str) -> Result<ArrayRef> {
    if let Some(list) = col.as_any().downcast_ref::<ListArray>() {
        Ok(list.value(row))
    } else if let Some(list) = col.as_any().downcast_ref::<LargeListArray>() {
        Ok(list.value(row))
    } else if let Some(list) = col.as_any().downcast_ref::<FixedSizeListArray>() {
        Ok(list.value(row))
    } else if let Some(list) = col.as_any().downcast_ref::<ListViewArray>() {
        Ok(list.value(row))
    } else if let Some(list) = col.as_any().downcast_ref::<LargeListViewArray>() {
        Ok(list.value(row))
    } else {
        exec_err!("to_xml: expected ListArray for field '{field_name}'")
    }
}

fn write_field(
    buf: &mut Writer<Vec<u8>>,
    col: &ArrayRef,
    row: usize,
    field: &Field,
    depth: usize,
    options: &ToXmlOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<()> {
    let name = field.name().as_str();

    if is_logical_null(col.as_ref(), row) {
        if let Some(ref nv) = options.null_value {
            push_indent(buf, depth, options);
            push_element(buf, name, &escape_text(nv), options)?;
        }
        return Ok(());
    }

    match field.data_type() {
        DataType::Dictionary(_, value_type) => {
            let sliced = col.slice(row, 1);
            let unpacked = unpack_if_encoded(&sliced)?;
            let inner_field = Field::new(name, value_type.as_ref().clone(), field.is_nullable())
                .with_metadata(field.metadata().clone());
            write_field(buf, &unpacked, 0, &inner_field, depth, options, cached_span)
        }
        DataType::RunEndEncoded(_, values_field) => {
            let sliced = col.slice(row, 1);
            let unpacked = unpack_if_encoded(&sliced)?;
            let metadata = if !field.metadata().is_empty() {
                field.metadata().clone()
            } else {
                values_field.metadata().clone()
            };
            let inner_field =
                Field::new(name, values_field.data_type().clone(), field.is_nullable())
                    .with_metadata(metadata);
            write_field(buf, &unpacked, 0, &inner_field, depth, options, cached_span)
        }
        DataType::Struct(child_fields) => {
            let child = col.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "to_xml: expected StructArray for field '{name}'"
                ))
            })?;
            write_struct(
                buf,
                child,
                row,
                child_fields,
                name,
                depth,
                options,
                cached_span,
            )?;
            Ok(())
        }
        DataType::List(item_field)
        | DataType::LargeList(item_field)
        | DataType::FixedSizeList(item_field, _)
        | DataType::ListView(item_field)
        | DataType::LargeListView(item_field) => {
            write_array(buf, col, row, name, item_field, depth, options, cached_span)
        }
        DataType::Map(_, _) => write_map(buf, col, row, name, depth, options, cached_span),
        _ => {
            let text = format_field_to_xml(
                col,
                row,
                field.data_type(),
                Some(field),
                options,
                cached_span,
            )?;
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
    col: &ArrayRef,
    row: usize,
    field_name: &str,
    item_field: &Field,
    depth: usize,
    options: &ToXmlOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<()> {
    let values = extract_list_slice(col, row, field_name)?;

    let unwrapped_item_dt = unwrap_dictionary_and_ree(item_field.data_type());
    let item_is_encoded = unwrapped_item_dt != item_field.data_type();
    let effective_item_field = match item_field.data_type() {
        DataType::RunEndEncoded(_, values_field) if item_field.metadata().is_empty() => {
            values_field.as_ref()
        }
        _ => item_field,
    };

    for item_idx in 0..values.len() {
        if is_logical_null(values.as_ref(), item_idx) {
            if let Some(ref nv) = options.null_value {
                push_indent(buf, depth, options);
                push_element(buf, field_name, &escape_text(nv), options)?;
            }
            continue;
        }
        let unpacked;
        let (elem_arr, elem_row) = if item_is_encoded {
            unpacked = unpack_if_encoded(&values.slice(item_idx, 1))?;
            (&unpacked, 0)
        } else {
            (&values, item_idx)
        };
        match unwrapped_item_dt {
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
                    cached_span,
                )?;
            }
            DataType::List(inner_field)
            | DataType::LargeList(inner_field)
            | DataType::FixedSizeList(inner_field, _)
            | DataType::ListView(inner_field)
            | DataType::LargeListView(inner_field) => {
                push_indent(buf, depth, options);
                check_name(field_name, options)?;
                buf.write_event(Event::Start(BytesStart::new(field_name)))?;
                write_array(
                    buf,
                    elem_arr,
                    elem_row,
                    options.array_element_name.as_str(),
                    inner_field,
                    depth + 1,
                    options,
                    cached_span,
                )?;
                push_indent(buf, depth, options);
                buf.write_event(Event::End(BytesEnd::new(field_name)))?;
            }
            _ => {
                let text = format_field_to_xml(
                    elem_arr,
                    elem_row,
                    unwrapped_item_dt,
                    Some(effective_item_field),
                    options,
                    cached_span,
                )?;
                push_indent(buf, depth, options);
                push_element(buf, field_name, &escape_text(&text), options)?;
            }
        }
    }

    Ok(())
}

fn write_map(
    buf: &mut Writer<Vec<u8>>,
    col: &ArrayRef,
    row: usize,
    field_name: &str,
    depth: usize,
    options: &ToXmlOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<()> {
    let map_array = col.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "to_xml: expected MapArray for field '{field_name}'"
        ))
    })?;

    let entries = map_array.value(row);
    let num_entries = entries.len();
    let val_field = entries
        .fields()
        .iter()
        .find(|f| f.name() == SAIL_MAP_VALUE_FIELD_NAME)
        .map(Arc::as_ref);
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

    let key_acc = StringColumnAccessor::try_from_array(keys.as_ref()).map_err(|_| {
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
        write_map_entry(
            &mut inner,
            values,
            i,
            val_field,
            key,
            depth + 1,
            options,
            cached_span,
        )?;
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
    values: &ArrayRef,
    i: usize,
    val_field: Option<&Field>,
    key: &str,
    depth: usize,
    options: &ToXmlOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<()> {
    if is_logical_null(values.as_ref(), i) {
        if let Some(ref nv) = options.null_value {
            push_indent(buf, depth, options);
            push_element(buf, key, &escape_text(nv), options)?;
        }
        return Ok(());
    }

    match values.data_type() {
        DataType::Dictionary(_, _) => {
            let unpacked = unpack_if_encoded(&values.slice(i, 1))?;
            return write_map_entry(
                buf,
                &unpacked,
                0,
                val_field,
                key,
                depth,
                options,
                cached_span,
            );
        }
        DataType::RunEndEncoded(_, values_field) => {
            let unpacked = unpack_if_encoded(&values.slice(i, 1))?;
            let next_field = val_field
                .filter(|f| !f.metadata().is_empty())
                .or(Some(values_field.as_ref()));
            return write_map_entry(
                buf,
                &unpacked,
                0,
                next_field,
                key,
                depth,
                options,
                cached_span,
            );
        }
        DataType::Struct(child_fields) => {
            let child = values
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "to_xml: expected StructArray for map value '{key}'"
                    ))
                })?;
            write_struct(
                buf,
                child,
                i,
                child_fields,
                key,
                depth,
                options,
                cached_span,
            )?;
        }
        DataType::List(item_field)
        | DataType::LargeList(item_field)
        | DataType::FixedSizeList(item_field, _)
        | DataType::ListView(item_field)
        | DataType::LargeListView(item_field) => {
            let array_values = extract_list_slice(values, i, key)?;
            for elem_idx in 0..array_values.len() {
                if is_logical_null(array_values.as_ref(), elem_idx) {
                    if let Some(ref nv) = options.null_value {
                        push_indent(buf, depth, options);
                        push_element(buf, key, &escape_text(nv), options)?;
                    }
                } else if let DataType::Struct(child_fields) =
                    unwrap_dictionary_and_ree(item_field.data_type())
                {
                    let (elem_arr, elem_row) = if unwrap_dictionary_and_ree(item_field.data_type())
                        != item_field.data_type()
                    {
                        (unpack_if_encoded(&array_values.slice(elem_idx, 1))?, 0)
                    } else {
                        (array_values.clone(), elem_idx)
                    };
                    let child =
                        elem_arr
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(format!(
                                    "to_xml: expected StructArray in map array value '{key}'"
                                ))
                            })?;
                    write_struct(
                        buf,
                        child,
                        elem_row,
                        child_fields,
                        key,
                        depth,
                        options,
                        cached_span,
                    )?;
                } else {
                    let text = format_field_to_xml(
                        &array_values,
                        elem_idx,
                        item_field.data_type(),
                        Some(item_field.as_ref()),
                        options,
                        cached_span,
                    )?;
                    push_indent(buf, depth, options);
                    push_element(buf, key, &escape_text(&text), options)?;
                }
            }
        }
        val_dt => {
            let text = format_field_to_xml(values, i, val_dt, val_field, options, cached_span)?;
            push_indent(buf, depth, options);
            push_element(buf, key, &escape_text(&text), options)?;
        }
    }

    Ok(())
}

fn format_field_to_xml(
    array: &ArrayRef,
    row_idx: usize,
    data_type: &DataType,
    field: Option<&Field>,
    options: &ToXmlOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    match data_type {
        DataType::Dictionary(_, value_type) => {
            let unpacked = unpack_if_encoded(&array.slice(row_idx, 1))?;
            format_field_to_xml(&unpacked, 0, value_type, field, options, cached_span)
        }
        DataType::RunEndEncoded(_, values_field) => {
            let unpacked = unpack_if_encoded(&array.slice(row_idx, 1))?;
            let next_field = field
                .filter(|f| !f.metadata().is_empty())
                .or(Some(values_field.as_ref()));
            format_field_to_xml(
                &unpacked,
                0,
                values_field.data_type(),
                next_field,
                options,
                cached_span,
            )
        }
        DataType::Timestamp(time_unit, tz_opt) => {
            format_timestamp_field(array, row_idx, time_unit, tz_opt, options, cached_span)
        }
        DataType::Date32 => {
            let arr = array
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| exec_datafusion_err!("Expected Date32Array"))?;
            format_structured_date32_checked(arr.value(row_idx), &options.date_format)
        }
        DataType::Date64 => {
            let arr = array
                .as_primitive_opt::<Date64Type>()
                .ok_or_else(|| exec_datafusion_err!("Expected Date64Array"))?;
            format_structured_date64_checked(arr.value(row_idx), &options.date_format)
        }
        DataType::Duration(_) | DataType::Interval(_) => {
            format_structured_interval_or_duration(array.as_ref(), row_idx, field)
        }
        DataType::Time32(TimeUnit::Second) => {
            let arr = array
                .as_primitive_opt::<Time32SecondType>()
                .ok_or_else(|| exec_datafusion_err!("Expected Time32SecondArray"))?;
            format_structured_time32(
                arr.value(row_idx),
                TimeUnit::Second,
                options.time_format.as_ref(),
            )
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let arr = array
                .as_primitive_opt::<Time32MillisecondType>()
                .ok_or_else(|| exec_datafusion_err!("Expected Time32MillisecondArray"))?;
            format_structured_time32(
                arr.value(row_idx),
                TimeUnit::Millisecond,
                options.time_format.as_ref(),
            )
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let arr = array
                .as_primitive_opt::<Time64MicrosecondType>()
                .ok_or_else(|| exec_datafusion_err!("Expected Time64MicrosecondArray"))?;
            format_structured_time64(
                arr.value(row_idx),
                TimeUnit::Microsecond,
                options.time_format.as_ref(),
            )
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let arr = array
                .as_primitive_opt::<Time64NanosecondType>()
                .ok_or_else(|| exec_datafusion_err!("Expected Time64NanosecondArray"))?;
            format_structured_time64(
                arr.value(row_idx),
                TimeUnit::Nanosecond,
                options.time_format.as_ref(),
            )
        }
        DataType::Decimal32(p, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal32Type>()
                .ok_or_else(|| exec_datafusion_err!("Expected Decimal32Array"))?;
            Ok(Decimal32Type::format_decimal(
                arr.value(row_idx),
                *p,
                *scale,
            ))
        }
        DataType::Decimal64(p, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal64Type>()
                .ok_or_else(|| exec_datafusion_err!("Expected Decimal64Array"))?;
            Ok(Decimal64Type::format_decimal(
                arr.value(row_idx),
                *p,
                *scale,
            ))
        }
        DataType::Decimal128(p, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal128Type>()
                .ok_or_else(|| exec_datafusion_err!("Expected Decimal128Array"))?;
            Ok(Decimal128Type::format_decimal(
                arr.value(row_idx),
                *p,
                *scale,
            ))
        }
        DataType::Decimal256(p, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal256Type>()
                .ok_or_else(|| exec_datafusion_err!("Expected Decimal256Array"))?;
            Ok(Decimal256Type::format_decimal(
                arr.value(row_idx),
                *p,
                *scale,
            ))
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
        ScalarValue::Float16(Some(v)) => Ok(format_single(v.to_f32())),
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
    let mut output = String::with_capacity(value.len().saturating_mul(3).saturating_add(2));
    output.push('[');
    for (i, byte) in value.iter().enumerate() {
        if i > 0 {
            output.push(' ');
        }
        let _ = std::fmt::Write::write_fmt(&mut output, format_args!("{byte:02X}"));
    }
    output.push(']');
    output
}

fn format_timestamp_field(
    array: &ArrayRef,
    row_idx: usize,
    time_unit: &TimeUnit,
    tz_opt: &Option<Arc<str>>,
    options: &ToXmlOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    let ticks = match time_unit {
        TimeUnit::Second => array
            .as_primitive_opt::<TimestampSecondType>()
            .ok_or_else(|| exec_datafusion_err!("Expected TimestampSecondArray"))?
            .value(row_idx),
        TimeUnit::Millisecond => array
            .as_primitive_opt::<TimestampMillisecondType>()
            .ok_or_else(|| exec_datafusion_err!("Expected TimestampMillisecondArray"))?
            .value(row_idx),
        TimeUnit::Microsecond => array
            .as_primitive_opt::<TimestampMicrosecondType>()
            .ok_or_else(|| exec_datafusion_err!("Expected TimestampMicrosecondArray"))?
            .value(row_idx),
        TimeUnit::Nanosecond => array
            .as_primitive_opt::<TimestampNanosecondType>()
            .ok_or_else(|| exec_datafusion_err!("Expected TimestampNanosecondArray"))?
            .value(row_idx),
    };
    if tz_opt.is_some() {
        format_structured_timestamp_ltz_with_span(
            ticks,
            *time_unit,
            &options.timestamp_ltz_format,
            options.timezone,
            &options.timezone_id,
            cached_span,
        )
    } else {
        format_structured_timestamp_ntz(ticks, *time_unit, &options.timestamp_ntz_format)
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

fn to_struct_array(col: &ColumnarValue) -> Result<StructArray> {
    let array = match col {
        ColumnarValue::Array(arr) => unpack_if_encoded(arr)?,
        ColumnarValue::Scalar(s) => unpack_if_encoded(&s.to_array()?)?,
    };
    array
        .as_any()
        .downcast_ref::<StructArray>()
        .cloned()
        .ok_or_else(|| {
            DataFusionError::Internal("to_xml: expected StructArray as first argument".to_string())
        })
}

fn to_map_array(col: &ColumnarValue) -> Result<MapArray> {
    let array = match col {
        ColumnarValue::Array(arr) => unpack_if_encoded(arr)?,
        ColumnarValue::Scalar(s) => unpack_if_encoded(&s.to_array()?)?,
    };
    array
        .as_any()
        .downcast_ref::<MapArray>()
        .cloned()
        .ok_or_else(|| {
            DataFusionError::Plan("to_xml: second argument must be a map literal".to_string())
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

    impl Default for ToXmlOptions {
        #[expect(clippy::expect_used)]
        fn default() -> Self {
            Self::try_default("UTC").expect("default ToXmlOptions should be valid")
        }
    }

    fn format_decimal128(value: i128, scale: i8) -> String {
        Decimal128Type::format_decimal(value, 38, scale)
    }
}
