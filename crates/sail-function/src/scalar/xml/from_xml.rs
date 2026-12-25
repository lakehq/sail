// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::kernels::cast_utils::parse_decimal;
use datafusion::arrow::datatypes::*;
use datafusion_common::config::ConfigOptions;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use half::f16;
use sail_common::datetime::calendar::MILLIS_PER_DAY;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use super::reader;
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, finish_timestamp_array, scalar_str_ref,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::utils::structured::{
    DATE_FORMAT_DEFAULT, NullEntryPolicy, PinnedTimeZone, StructuredOptionsMap,
    StructuredTemporalOptions, TimeArrayBuilder, coerce_string_options_map,
    parse_structured_date32, parse_structured_time_nanos, parse_structured_timestamp,
    resolve_structured_data_type, short_circuit_first_arg_empty_or_null,
};

/// UDF implementation of `from_xml`, similar to `XmlToStructs` in Spark.
/// Parses an XML string column into a struct column using a user-provided schema.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromXml {
    session_timezone: PinnedTimeZone,
    default_timestamp_ntz: bool,
    signature: Signature,
}

impl FromXml {
    pub const FROM_XML_NAME: &'static str = "from_xml";

    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            default_timestamp_ntz: false,
            // Time-only timestamps use the current date in the effective time zone.
            signature: Signature::user_defined(Volatility::Stable),
        }
    }

    pub fn with_timestamp_ntz(mut self, timestamp_ntz: bool) -> Self {
        self.default_timestamp_ntz = timestamp_ntz;
        self
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }

    pub fn default_timestamp_ntz(&self) -> bool {
        self.default_timestamp_ntz
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParseMode {
    Permissive,
    FailFast,
}

#[derive(Debug)]
struct FromXmlOptions {
    null_value: Option<String>,
    ignore_surrounding_spaces: bool,
    ignore_namespace: bool,
    exclude_attribute: bool,
    attribute_prefix: String,
    value_tag: String,
    temporal: StructuredTemporalOptions,
    mode: ParseMode,
}

impl FromXmlOptions {
    const NULL_VALUE_OPTION: &'static str = "nullValue";
    const IGNORE_SURROUNDING_SPACES_OPTION: &'static str = "ignoreSurroundingSpaces";
    const ATTRIBUTE_PREFIX_OPTION: &'static str = "attributePrefix";
    const ATTRIBUTE_PREFIX_DEFAULT: &'static str = "_";
    const VALUE_TAG_OPTION: &'static str = "valueTag";
    const VALUE_TAG_DEFAULT: &'static str = "_VALUE";
    const PREFER_DATE_OPTION: &'static str = "preferDate";
    const MODE_OPTION: &'static str = "mode";

    fn from_options_map(
        options_map: &StructuredOptionsMap,
        session_timezone: &PinnedTimeZone,
        config: &ConfigOptions,
    ) -> Result<Self> {
        let null_value = options_map.get(Self::NULL_VALUE_OPTION).map(str::to_string);
        let ignore_surrounding_spaces =
            options_map.get_bool(Self::IGNORE_SURROUNDING_SPACES_OPTION, true)?;
        let attribute_prefix = options_map
            .get(Self::ATTRIBUTE_PREFIX_OPTION)
            .unwrap_or(Self::ATTRIBUTE_PREFIX_DEFAULT)
            .to_string();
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
        let prefer_date = options_map.get_bool(Self::PREFER_DATE_OPTION, true)?;
        let mut temporal = StructuredTemporalOptions::from_options_map(
            session_timezone,
            config,
            options_map,
            false,
        )?;
        if prefer_date && temporal.date_format.is_none() {
            temporal.date_format = Some(DateTimeFormat::for_parsing_cached(DATE_FORMAT_DEFAULT)?);
        }
        let mode = match options_map
            .get(Self::MODE_OPTION)
            .map(str::to_ascii_uppercase)
            .as_deref()
        {
            None | Some("PERMISSIVE") => ParseMode::Permissive,
            Some("FAILFAST") => ParseMode::FailFast,
            Some(other) => {
                return plan_err!("`mode` must be PERMISSIVE or FAILFAST, got '{other}'");
            }
        };
        Ok(Self {
            null_value,
            ignore_surrounding_spaces,
            ignore_namespace: options_map.get_bool("ignoreNamespace", false)?,
            exclude_attribute: options_map.get_bool("excludeAttribute", false)?,
            attribute_prefix,
            value_tag,
            temporal,
            mode,
        })
    }
}

impl ScalarUDFImpl for FromXml {
    fn name(&self) -> &str {
        Self::FROM_XML_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `XmlToStructs.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/xmlExpressions.scala#L70>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let Some(schema_str) = args
            .scalar_arguments
            .get(1)
            .and_then(|opt| opt.as_ref())
            .and_then(|scalar| scalar_str_ref(scalar).ok().flatten())
        else {
            return plan_err!(
                "`{}` requires the schema argument to be a string literal",
                Self::FROM_XML_NAME
            );
        };
        let dt = parse_xml_schema(
            schema_str,
            self.session_timezone.as_str(),
            self.default_timestamp_ntz,
        )?;
        Ok(Arc::new(Field::new(self.name(), dt, true)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let is_str_or_null = |dt: &DataType| {
            let leaf = unwrap_dictionary_and_ree(dt);
            leaf.is_string() || leaf.is_null()
        };
        let is_str = |dt: &DataType| unwrap_dictionary_and_ree(dt).is_string();
        match arg_types {
            [xml_dt, schema_dt] if is_str_or_null(xml_dt) && is_str(schema_dt) => {
                Ok(vec![xml_dt.clone(), schema_dt.clone()])
            }
            [xml_dt, schema_dt, opts_dt] if is_str_or_null(xml_dt) && is_str(schema_dt) => {
                let coerced_opts = coerce_string_options_map(opts_dt, Self::FROM_XML_NAME)?;
                Ok(vec![xml_dt.clone(), schema_dt.clone(), coerced_opts])
            }
            _ => plan_err!(
                "`{}` requires 2 or 3 arguments: xml STRING, schema STRING, options MAP (optional), got {:?}",
                Self::FROM_XML_NAME,
                arg_types
            ),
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
        if !(2..=3).contains(&args.len()) {
            return exec_err!(
                "`{}` requires 2 or 3 arguments, got {}",
                Self::FROM_XML_NAME,
                args.len()
            );
        }
        let dt = return_field.data_type();
        if let Some(short) = short_circuit_first_arg_empty_or_null(&args, dt, number_rows)? {
            return Ok(short);
        }
        let Some(first_arg) = args.first() else {
            return exec_err!("`{}` requires 2 or 3 arguments, got 0", Self::FROM_XML_NAME);
        };
        let DataType::Struct(fields) = dt else {
            return exec_err!(
                "`{}` schema must resolve to a STRUCT type, got {dt:?}",
                Self::FROM_XML_NAME
            );
        };

        let options_map = match args.get(2) {
            Some(opts_col) => StructuredOptionsMap::parse_columnar(
                opts_col,
                NullEntryPolicy::IgnoreNullKeysAllowNullValues,
                Self::FROM_XML_NAME,
            )?,
            None => StructuredOptionsMap::default(),
        };
        let options = FromXmlOptions::from_options_map(
            &options_map,
            &self.session_timezone,
            config_options.as_ref(),
        )?;

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let xml_rows = StringArgAccessor::try_from_columnar(
            first_arg,
            if all_scalars { 1 } else { number_rows },
        )?;
        let array = parse_xml_rows(&xml_rows, fields, &options)?;
        if all_scalars {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn parse_xml_rows(
    xml_rows: &StringArgAccessor,
    fields: &Fields,
    options: &FromXmlOptions,
) -> Result<ArrayRef> {
    let mut builder = create_struct_builder(fields, xml_rows.len())?;

    for i in 0..xml_rows.len() {
        let Some(xml_str) = xml_rows.value_at(i) else {
            append_null_struct(&mut builder)?;
            continue;
        };
        parse_xml_into_builder(xml_str, &mut builder, options)?;
    }

    finish_struct_builder(builder)
}

fn parse_xml_schema(schema: &str, session_timezone: &str, timestamp_ntz: bool) -> Result<DataType> {
    let schema = schema.trim();
    let data_type = sail_sql_analyzer::data_type::parse_schema(schema)
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse schema '{schema}': {e}")))?;
    resolve_structured_data_type(&data_type, session_timezone, timestamp_ntz)
}

enum XmlFieldBuilder {
    Boolean(BooleanBuilder),
    Int8(Int8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float16(Float16Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal32 {
        builder: Decimal32Builder,
        precision: u8,
        scale: i8,
    },
    Decimal64 {
        builder: Decimal64Builder,
        precision: u8,
        scale: i8,
    },
    Decimal128 {
        builder: Decimal128Builder,
        precision: u8,
        scale: i8,
    },
    Decimal256 {
        builder: Decimal256Builder,
        precision: u8,
        scale: i8,
    },
    String(StringBuilder),
    Date32(Date32Builder),
    Date64(Date64Builder),
    Time(TimeArrayBuilder),
    Timestamp {
        unit: TimeUnit,
        tz: Option<Arc<str>>,
        values: Vec<i64>,
        nulls: NullBufferBuilder,
    },
    List {
        field: FieldRef,
        offsets: Vec<i32>,
        values: Box<XmlFieldBuilder>,
        nulls: Vec<bool>,
    },
    Struct {
        fields: Fields,
        children: Vec<XmlFieldBuilder>,
        nulls: Vec<bool>,
    },
    Unsupported {
        data_type: DataType,
        count: usize,
    },
}

struct TopLevelStructBuilder {
    fields: Fields,
    children: Vec<XmlFieldBuilder>,
    nulls: Vec<bool>,
}

enum XmlFieldValue<'a> {
    Null,
    Text(Cow<'a, str>),
    List(Vec<Self>),
    Struct(Vec<Self>),
}

fn create_field_builder(target_field: &Field, capacity: usize) -> Result<XmlFieldBuilder> {
    let data_type = target_field.data_type();
    match data_type {
        DataType::Boolean => Ok(XmlFieldBuilder::Boolean(BooleanBuilder::with_capacity(
            capacity,
        ))),
        DataType::Int8 => Ok(XmlFieldBuilder::Int8(Int8Builder::with_capacity(capacity))),
        DataType::Int16 => Ok(XmlFieldBuilder::Int16(Int16Builder::with_capacity(
            capacity,
        ))),
        DataType::Int32 => Ok(XmlFieldBuilder::Int32(Int32Builder::with_capacity(
            capacity,
        ))),
        DataType::Int64 => Ok(XmlFieldBuilder::Int64(Int64Builder::with_capacity(
            capacity,
        ))),
        DataType::Float16 => Ok(XmlFieldBuilder::Float16(Float16Builder::with_capacity(
            capacity,
        ))),
        DataType::Float32 => Ok(XmlFieldBuilder::Float32(Float32Builder::with_capacity(
            capacity,
        ))),
        DataType::Float64 => Ok(XmlFieldBuilder::Float64(Float64Builder::with_capacity(
            capacity,
        ))),
        DataType::Decimal32(precision, scale) => Ok(XmlFieldBuilder::Decimal32 {
            builder: Decimal32Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| DataFusionError::Internal(format!("Decimal32 builder error: {e}")))?,
            precision: *precision,
            scale: *scale,
        }),
        DataType::Decimal64(precision, scale) => Ok(XmlFieldBuilder::Decimal64 {
            builder: Decimal64Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| DataFusionError::Internal(format!("Decimal64 builder error: {e}")))?,
            precision: *precision,
            scale: *scale,
        }),
        DataType::Decimal128(precision, scale) => Ok(XmlFieldBuilder::Decimal128 {
            builder: Decimal128Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| DataFusionError::Internal(format!("Decimal128 builder error: {e}")))?,
            precision: *precision,
            scale: *scale,
        }),
        DataType::Decimal256(precision, scale) => Ok(XmlFieldBuilder::Decimal256 {
            builder: Decimal256Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| DataFusionError::Internal(format!("Decimal256 builder error: {e}")))?,
            precision: *precision,
            scale: *scale,
        }),
        DataType::Utf8 => Ok(XmlFieldBuilder::String(StringBuilder::with_capacity(
            capacity,
            capacity.saturating_mul(16),
        ))),
        DataType::Date32 => Ok(XmlFieldBuilder::Date32(Date32Builder::with_capacity(
            capacity,
        ))),
        DataType::Date64 => Ok(XmlFieldBuilder::Date64(Date64Builder::with_capacity(
            capacity,
        ))),
        DataType::Time32(_) | DataType::Time64(_) => Ok(XmlFieldBuilder::Time(
            TimeArrayBuilder::try_from_field(target_field, capacity)?,
        )),
        DataType::Timestamp(unit, tz) => Ok(XmlFieldBuilder::Timestamp {
            unit: *unit,
            tz: tz.clone(),
            values: Vec::with_capacity(capacity),
            nulls: NullBufferBuilder::new(capacity),
        }),
        DataType::List(item_field) => {
            let values = create_field_builder(item_field.as_ref(), capacity)?;
            let mut offsets = Vec::with_capacity(capacity.saturating_add(1));
            offsets.push(0_i32);
            Ok(XmlFieldBuilder::List {
                field: item_field.clone(),
                offsets,
                values: Box::new(values),
                nulls: Vec::with_capacity(capacity),
            })
        }
        DataType::Struct(fields) => {
            let children = fields
                .iter()
                .map(|f| create_field_builder(f.as_ref(), capacity))
                .collect::<Result<Vec<_>>>()?;
            Ok(XmlFieldBuilder::Struct {
                fields: fields.clone(),
                children,
                nulls: Vec::with_capacity(capacity),
            })
        }
        other => Ok(XmlFieldBuilder::Unsupported {
            data_type: other.clone(),
            count: 0,
        }),
    }
}

fn create_struct_builder(fields: &Fields, capacity: usize) -> Result<TopLevelStructBuilder> {
    let children = fields
        .iter()
        .map(|f| create_field_builder(f.as_ref(), capacity))
        .collect::<Result<Vec<_>>>()?;
    Ok(TopLevelStructBuilder {
        fields: fields.clone(),
        children,
        nulls: Vec::with_capacity(capacity),
    })
}

fn append_null_struct(builder: &mut TopLevelStructBuilder) -> Result<()> {
    builder.nulls.push(false);
    for child in builder.children.iter_mut() {
        append_null_to_field(child)?;
    }
    Ok(())
}

fn append_null_children_struct(builder: &mut TopLevelStructBuilder) -> Result<()> {
    builder.nulls.push(true);
    for child in builder.children.iter_mut() {
        append_null_to_field(child)?;
    }
    Ok(())
}

fn append_null_to_field(builder: &mut XmlFieldBuilder) -> Result<()> {
    match builder {
        XmlFieldBuilder::Boolean(b) => b.append_null(),
        XmlFieldBuilder::Int8(b) => b.append_null(),
        XmlFieldBuilder::Int16(b) => b.append_null(),
        XmlFieldBuilder::Int32(b) => b.append_null(),
        XmlFieldBuilder::Int64(b) => b.append_null(),
        XmlFieldBuilder::Float16(b) => b.append_null(),
        XmlFieldBuilder::Float32(b) => b.append_null(),
        XmlFieldBuilder::Float64(b) => b.append_null(),
        XmlFieldBuilder::Decimal32 { builder: b, .. } => b.append_null(),
        XmlFieldBuilder::Decimal64 { builder: b, .. } => b.append_null(),
        XmlFieldBuilder::Decimal128 { builder: b, .. } => b.append_null(),
        XmlFieldBuilder::Decimal256 { builder: b, .. } => b.append_null(),
        XmlFieldBuilder::String(b) => b.append_null(),
        XmlFieldBuilder::Date32(b) => b.append_null(),
        XmlFieldBuilder::Date64(b) => b.append_null(),
        XmlFieldBuilder::Time(tb) => tb.append_null(),
        XmlFieldBuilder::Timestamp { values, nulls, .. } => {
            values.push(0);
            nulls.append_null();
        }
        XmlFieldBuilder::List { offsets, nulls, .. } => {
            nulls.push(false);
            let curr = offsets.last().copied().unwrap_or(0);
            offsets.push(curr);
        }
        XmlFieldBuilder::Struct {
            children, nulls, ..
        } => {
            nulls.push(false);
            for child in children.iter_mut() {
                append_null_to_field(child)?;
            }
        }
        XmlFieldBuilder::Unsupported { count, .. } => *count += 1,
    }
    Ok(())
}

fn parse_xml_root_fields<'a>(
    arena: &'a mut xot::Xot,
    xml: &str,
    fields: &Fields,
    builders: &[XmlFieldBuilder],
    options: &FromXmlOptions,
) -> Result<Vec<XmlFieldValue<'a>>> {
    let doc_node = reader::parse(arena, xml, reader::ParseMode::Struct)
        .map_err(|e| DataFusionError::Execution(format!("Invalid XML: {e}")))?;
    let root = arena
        .document_element(doc_node.node)
        .map_err(|e| DataFusionError::Execution(format!("No root element: {e}")))?;
    read_xml_fields(arena, root, fields, builders, options)
}

fn parse_xml_into_builder(
    xml: &str,
    builder: &mut TopLevelStructBuilder,
    options: &FromXmlOptions,
) -> Result<()> {
    let mut arena = xot::Xot::new();
    // Parse and validate XML structure before mutating any child builders so permissive
    // mode can append an all-null row without partial-append length mismatches.
    let parsed =
        parse_xml_root_fields(&mut arena, xml, &builder.fields, &builder.children, options);

    match parsed {
        Ok(values) => {
            builder.nulls.push(true);
            for (child, value) in builder.children.iter_mut().zip(values) {
                append_xml_value(value, child, options)?;
            }
            Ok(())
        }
        Err(e) if options.mode == ParseMode::FailFast => Err(e),
        Err(_) => append_null_children_struct(builder),
    }
}

fn read_xml_fields<'a>(
    xot: &'a xot::Xot,
    parent: xot::Node,
    fields: &Fields,
    builders: &[XmlFieldBuilder],
    options: &FromXmlOptions,
) -> Result<Vec<XmlFieldValue<'a>>> {
    fields
        .iter()
        .zip(builders)
        .map(|(field, builder)| read_xml_field(xot, parent, field.name(), builder, options))
        .collect()
}

fn read_xml_field<'a>(
    xot: &'a xot::Xot,
    parent: xot::Node,
    field_name: &str,
    builder: &XmlFieldBuilder,
    options: &FromXmlOptions,
) -> Result<XmlFieldValue<'a>> {
    if field_name == options.value_tag {
        let text = xot
            .children(parent)
            .filter_map(|child| match xot.value(child) {
                xot::Value::Text(text) if !is_xml_whitespace(text.get()) => Some(text.get()),
                _ => None,
            });
        if matches!(builder, XmlFieldBuilder::List { .. }) {
            let values: Vec<_> = text
                .map(|text| XmlFieldValue::Text(Cow::Borrowed(text)))
                .collect();
            return Ok(if values.is_empty() {
                XmlFieldValue::Null
            } else {
                XmlFieldValue::List(values)
            });
        }

        return Ok(text.last().map_or(XmlFieldValue::Null, |text| {
            XmlFieldValue::Text(Cow::Borrowed(text))
        }));
    }

    if let Some(attr_name) = field_name.strip_prefix(options.attribute_prefix.as_str()) {
        if let Some(val) = find_attribute(xot, parent, attr_name, options) {
            return Ok(XmlFieldValue::Text(Cow::Borrowed(val)));
        } else if !options.attribute_prefix.is_empty() {
            return Ok(XmlFieldValue::Null);
        }
    }

    let matches = child_elements_named(xot, parent, field_name, options);
    let Some(&last_match) = matches.last() else {
        return Ok(XmlFieldValue::Null);
    };
    match builder {
        XmlFieldBuilder::List { values, .. } => matches
            .into_iter()
            .map(|node| read_xml_element(xot, node, values, options))
            .collect::<Result<Vec<_>>>()
            .map(XmlFieldValue::List),
        _ => read_xml_element(xot, last_match, builder, options),
    }
}

fn read_xml_element<'a>(
    xot: &'a xot::Xot,
    node: xot::Node,
    builder: &XmlFieldBuilder,
    options: &FromXmlOptions,
) -> Result<XmlFieldValue<'a>> {
    match builder {
        XmlFieldBuilder::Struct {
            fields, children, ..
        } => read_xml_fields(xot, node, fields, children, options).map(XmlFieldValue::Struct),
        XmlFieldBuilder::String(_) => {
            element_markup(xot, node).map(|text| XmlFieldValue::Text(Cow::Owned(text)))
        }
        XmlFieldBuilder::List { .. } | XmlFieldBuilder::Unsupported { .. } => {
            Ok(XmlFieldValue::Null)
        }
        _ => scalar_element_text(xot, node).map(|opt| {
            opt.map_or(XmlFieldValue::Null, |text| {
                XmlFieldValue::Text(Cow::Borrowed(text))
            })
        }),
    }
}

fn append_xml_value(
    value: XmlFieldValue<'_>,
    builder: &mut XmlFieldBuilder,
    options: &FromXmlOptions,
) -> Result<()> {
    match (value, builder) {
        (XmlFieldValue::Null, builder) => append_null_to_field(builder)?,
        (XmlFieldValue::Text(text), builder) => {
            append_text(Some(&text), builder, options)?;
        }
        (
            XmlFieldValue::List(items),
            XmlFieldBuilder::List {
                offsets,
                values,
                nulls,
                ..
            },
        ) => {
            let item_len = i32::try_from(items.len()).map_err(|_| {
                exec_datafusion_err!(
                    "from_xml: list length {} overflows i32 offsets",
                    items.len()
                )
            })?;
            let end = offsets
                .last()
                .copied()
                .unwrap_or(0)
                .checked_add(item_len)
                .ok_or_else(|| exec_datafusion_err!("from_xml: list offset overflow"))?;
            for item in items {
                append_xml_value(item, values, options)?;
            }
            offsets.push(end);
            nulls.push(true);
        }
        (
            XmlFieldValue::Struct(fields),
            XmlFieldBuilder::Struct {
                children, nulls, ..
            },
        ) => {
            nulls.push(true);
            for (child, field) in children.iter_mut().zip(fields) {
                append_xml_value(field, child, options)?;
            }
        }
        _ => return internal_err!("from_xml: field value does not match its builder"),
    }
    Ok(())
}

fn append_text(
    text: Option<&str>,
    builder: &mut XmlFieldBuilder,
    options: &FromXmlOptions,
) -> Result<()> {
    let raw = match text {
        None => return append_null_to_field(builder),
        Some(s) if options.ignore_surrounding_spaces => s.trim_matches(|c| c <= '\u{20}'),
        Some(s) => s,
    };

    if let Some(nv) = &options.null_value
        && raw == nv.as_str()
    {
        return append_null_to_field(builder);
    }

    match builder {
        XmlFieldBuilder::Boolean(b) => match raw.to_ascii_lowercase().as_str() {
            "true" | "1" => b.append_value(true),
            "false" | "0" => b.append_value(false),
            _ => b.append_null(),
        },
        XmlFieldBuilder::Int8(b) => match raw.parse::<i8>() {
            Ok(v) => b.append_value(v),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Int16(b) => match raw.parse::<i16>() {
            Ok(v) => b.append_value(v),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Int32(b) => match raw.parse::<i32>() {
            Ok(v) => b.append_value(v),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Int64(b) => match raw.parse::<i64>() {
            Ok(v) => b.append_value(v),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Float16(b) => match raw.parse::<f64>() {
            Ok(v) => b.append_value(f16::from_f64(v)),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Float32(b) => match raw.parse::<f32>() {
            Ok(v) => b.append_value(v),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Float64(b) => match raw.parse::<f64>() {
            Ok(v) => b.append_value(v),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Decimal32 {
            builder: b,
            precision,
            scale,
        } => append_xml_decimal::<Decimal32Type>(b, raw, *precision, *scale),
        XmlFieldBuilder::Decimal64 {
            builder: b,
            precision,
            scale,
        } => append_xml_decimal::<Decimal64Type>(b, raw, *precision, *scale),
        XmlFieldBuilder::Decimal128 {
            builder: b,
            precision,
            scale,
        } => append_xml_decimal::<Decimal128Type>(b, raw, *precision, *scale),
        XmlFieldBuilder::Decimal256 {
            builder: b,
            precision,
            scale,
        } => append_xml_decimal::<Decimal256Type>(b, raw, *precision, *scale),
        XmlFieldBuilder::String(b) => b.append_value(raw),
        XmlFieldBuilder::Date32(b) => match parse_structured_date32(raw, &options.temporal) {
            Ok(days) => b.append_value(days),
            Err(e) if options.mode == ParseMode::FailFast => return Err(e),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Date64(b) => match parse_structured_date32(raw, &options.temporal)
            .and_then(|d| {
                i64::from(d)
                    .checked_mul(MILLIS_PER_DAY)
                    .ok_or_else(|| exec_datafusion_err!("Date32 {d} overflows Date64 milliseconds"))
            }) {
            Ok(ms) => b.append_value(ms),
            Err(e) if options.mode == ParseMode::FailFast => return Err(e),
            Err(_) => b.append_null(),
        },
        XmlFieldBuilder::Time(tb) => {
            match parse_structured_time_nanos(raw, &options.temporal)
                .and_then(|ns| tb.append_nanos(ns))
            {
                Ok(()) => {}
                Err(e) if options.mode == ParseMode::FailFast => return Err(e),
                Err(_) => tb.append_null(),
            }
        }
        XmlFieldBuilder::Timestamp {
            unit,
            tz,
            values,
            nulls,
        } => match parse_structured_timestamp(raw, *unit, tz.is_some(), &options.temporal) {
            Ok(ticks) => {
                values.push(ticks);
                nulls.append_non_null();
            }
            Err(e) if options.mode == ParseMode::FailFast => return Err(e),
            Err(_) => {
                values.push(0);
                nulls.append_null();
            }
        },
        XmlFieldBuilder::List { .. } | XmlFieldBuilder::Struct { .. } => {
            append_null_to_field(builder)?;
        }
        XmlFieldBuilder::Unsupported { count, .. } => *count += 1,
    }
    Ok(())
}

fn append_xml_decimal<T: DecimalType>(
    builder: &mut PrimitiveBuilder<T>,
    raw: &str,
    precision: u8,
    scale: i8,
) {
    match parse_decimal::<T>(&raw.replace(',', ""), precision, scale) {
        Ok(v) => builder.append_value(v),
        Err(_) => builder.append_null(),
    }
}

fn child_elements_named(
    xot: &xot::Xot,
    parent: xot::Node,
    name: &str,
    options: &FromXmlOptions,
) -> Vec<xot::Node> {
    xot.children(parent)
        .filter(|&child| {
            if let xot::Value::Element(el) = xot.value(child) {
                field_name(xot.local_name_str(el.name()), options) == name
            } else {
                false
            }
        })
        .collect()
}

fn is_xml_whitespace(text: &str) -> bool {
    text.trim_matches([' ', '\t', '\n', '\r']).is_empty()
}

fn scalar_element_text(xot: &xot::Xot, node: xot::Node) -> Result<Option<&str>> {
    let mut value = None;
    for child in xot.children(node) {
        match xot.value(child) {
            xot::Value::Text(text) if !is_xml_whitespace(text.get()) && value.is_none() => {
                value = Some(text.get());
            }
            xot::Value::Element(_) => {
                return exec_err!("Invalid XML: nested element in a scalar field");
            }
            xot::Value::Text(text) if !is_xml_whitespace(text.get()) => {
                return exec_err!("Invalid XML: unexpected text after scalar field value");
            }
            _ => {}
        }
    }
    Ok(value)
}

fn find_attribute<'a>(
    xot: &'a xot::Xot,
    node: xot::Node,
    attr_name: &str,
    options: &FromXmlOptions,
) -> Option<&'a str> {
    if options.exclude_attribute {
        return None;
    }
    xot.attributes(node)
        .iter()
        .filter(|(name, _)| field_name(xot.local_name_str(*name), options) == attr_name)
        .map(|(_, value)| value.as_str())
        .last()
}

fn field_name<'a>(name: &'a str, options: &FromXmlOptions) -> &'a str {
    if options.ignore_namespace {
        reader::local_name(name)
    } else {
        name
    }
}

// StAX returns the inner markup for STRING fields, with expanded empty tags and
// decoded text and attributes. Keep lexical names even with ignoreNamespace.
fn element_markup(xot: &xot::Xot, node: xot::Node) -> Result<String> {
    use quick_xml::events::attributes::Attribute;
    use quick_xml::events::{BytesEnd, BytesStart, BytesText, Event};
    use quick_xml::name::QName;
    use xot::NodeEdge;

    let mut writer = quick_xml::Writer::new(Vec::new());
    for edge in xot.traverse(node).filter(|edge| edge.node() != node) {
        match (edge, xot.value(edge.node())) {
            (NodeEdge::Start(child), xot::Value::Element(element)) => {
                let name = xot.local_name_str(element.name());
                let mut start = BytesStart::new(name);
                for (key, value) in xot.attributes(child).iter() {
                    start.push_attribute(Attribute {
                        key: QName(xot.local_name_str(key)),
                        value: Cow::Borrowed(value),
                    });
                }
                writer.write_event(Event::Start(start))?;
            }
            (NodeEdge::End(_), xot::Value::Element(element)) => {
                let name = xot.local_name_str(element.name());
                writer.write_event(Event::End(BytesEnd::new(name)))?;
            }
            (NodeEdge::Start(_), xot::Value::Text(text)) => {
                writer.write_event(Event::Text(BytesText::from_escaped(text.get())))?;
            }
            _ => {}
        }
    }

    String::from_utf8(writer.into_inner()).map_err(|e| DataFusionError::Execution(e.to_string()))
}

fn finish_field_builder(builder: XmlFieldBuilder) -> Result<ArrayRef> {
    match builder {
        XmlFieldBuilder::Boolean(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Int8(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Int16(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Int32(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Int64(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Float16(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Float32(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Float64(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Decimal32 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        XmlFieldBuilder::Decimal64 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        XmlFieldBuilder::Decimal128 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        XmlFieldBuilder::Decimal256 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        XmlFieldBuilder::String(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Date32(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Date64(mut b) => Ok(Arc::new(b.finish())),
        XmlFieldBuilder::Time(tb) => Ok(tb.finish()),
        XmlFieldBuilder::Timestamp {
            unit,
            tz,
            values,
            mut nulls,
        } => Ok(finish_timestamp_array(
            ScalarBuffer::from(values),
            nulls.finish(),
            unit,
            tz,
        )),
        XmlFieldBuilder::List {
            field,
            offsets,
            values,
            nulls,
        } => {
            let values_array = finish_field_builder(*values)?;
            Ok(Arc::new(ListArray::try_new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                values_array,
                Some(NullBuffer::from(nulls)),
            )?))
        }
        XmlFieldBuilder::Struct {
            fields,
            children,
            nulls,
        } => {
            let arrays = children
                .into_iter()
                .map(finish_field_builder)
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new(
                fields,
                arrays,
                Some(NullBuffer::from(nulls)),
            )?))
        }
        XmlFieldBuilder::Unsupported { data_type, count } => Ok(new_null_array(&data_type, count)),
    }
}

fn finish_struct_builder(builder: TopLevelStructBuilder) -> Result<ArrayRef> {
    let arrays = builder
        .children
        .into_iter()
        .map(finish_field_builder)
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new(
        builder.fields,
        arrays,
        Some(NullBuffer::from(builder.nulls)),
    )?))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

    fn run_opt(xml: Option<&str>, schema: &str) -> Result<ArrayRef> {
        let xml_arr = Arc::new(StringArray::from(vec![xml])) as ArrayRef;
        let schema_scalar = ScalarValue::Utf8(Some(schema.to_string()));
        let udf = FromXml::new(Arc::from(DEFAULT_SESSION_TIMEZONE));
        let arg_fields = vec![
            Arc::new(Field::new("xml", DataType::Utf8, true)),
            Arc::new(Field::new("schema", DataType::Utf8, false)),
        ];
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, Some(&schema_scalar)],
        })?;
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(xml_arr),
                ColumnarValue::Scalar(schema_scalar),
            ],
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        out.to_array(1)
    }

    fn run(xml: &str, schema: &str) -> Result<ArrayRef> {
        run_opt(Some(xml), schema)
    }

    fn col(result: &ArrayRef, name: &str) -> ArrayRef {
        result
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column_by_name(name)
            .unwrap()
            .clone()
    }

    #[test]
    fn test_primitives() -> Result<()> {
        let r = run("<p><a>1</a><b>0.8</b></p>", "a INT, b DOUBLE")?;
        assert_eq!(
            col(&r, "a")
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            1
        );
        assert!(
            (col(&r, "b")
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
                - 0.8)
                .abs()
                < 1e-9
        );
        Ok(())
    }

    #[test]
    fn test_missing_tag_is_null() -> Result<()> {
        let r = run("<p><b>1</b></p>", "a INT, b INT")?;
        assert!(col(&r, "a").is_null(0));
        assert_eq!(
            col(&r, "b")
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            1
        );
        Ok(())
    }

    #[test]
    fn test_empty_tag_string_is_empty_string() -> Result<()> {
        let r = run("<p><a></a></p>", "a STRING")?;
        assert_eq!(
            col(&r, "a")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            ""
        );
        Ok(())
    }

    #[test]
    fn test_empty_tag_int_is_null() -> Result<()> {
        let r = run("<p><a></a></p>", "a INT")?;
        assert!(col(&r, "a").is_null(0));
        Ok(())
    }

    #[test]
    fn test_null_input_is_null_struct() -> Result<()> {
        let r = run_opt(None, "a INT")?;
        assert!(r.is_null(0));
        Ok(())
    }

    #[test]
    fn test_root_tag_ignored() -> Result<()> {
        for xml in &[
            "<ROW><a>1</a></ROW>",
            "<record><a>1</a></record>",
            "<p><a>1</a></p>",
        ] {
            let r = run(xml, "a INT")?;
            assert_eq!(
                col(&r, "a")
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                1
            );
        }
        Ok(())
    }

    #[test]
    fn test_xml_entities_unescaped() -> Result<()> {
        let r = run("<p><s>a &lt; b</s></p>", "s STRING")?;
        assert_eq!(
            col(&r, "s")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "a < b"
        );
        Ok(())
    }

    #[test]
    fn test_attribute_prefix() -> Result<()> {
        let r = run(
            r#"<p id="99"><name>Alice</name></p>"#,
            "_id STRING, name STRING",
        )?;
        assert_eq!(
            col(&r, "_id")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "99"
        );
        assert_eq!(
            col(&r, "name")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "Alice"
        );
        Ok(())
    }

    #[test]
    fn test_repeated_tags_array() -> Result<()> {
        let r = run("<p><a>1</a><a>2</a><a>3</a></p>", "a ARRAY<INT>")?;
        let list = col(&r, "a")
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap()
            .value(0);
        let ints = list.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ints.len(), 3);
        assert_eq!(ints.value(0), 1);
        assert_eq!(ints.value(1), 2);
        assert_eq!(ints.value(2), 3);
        Ok(())
    }

    #[test]
    fn test_nested_struct() -> Result<()> {
        let r = run(
            "<p><student><name>Bob</name><rank>1</rank></student></p>",
            "student STRUCT<name: STRING, rank: INT>",
        )?;
        let nested = col(&r, "student")
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone();
        let name = nested.column_by_name("name").unwrap();
        assert_eq!(
            name.as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "Bob"
        );
        Ok(())
    }

    #[test]
    fn test_boolean() -> Result<()> {
        let r = run("<p><flag>true</flag></p>", "flag BOOLEAN")?;
        assert!(
            col(&r, "flag")
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0)
        );
        let r = run("<p><flag>false</flag></p>", "flag BOOLEAN")?;
        assert!(
            !col(&r, "flag")
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0)
        );
        Ok(())
    }
}
