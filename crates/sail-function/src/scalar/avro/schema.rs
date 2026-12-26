// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use apache_avro::Schema;
use apache_avro::schema::Name;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow_avro::reader::{Decoder, DecoderMode, ReaderBuilder};
use datafusion::arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
use datafusion_common::{Result, exec_datafusion_err, plan_datafusion_err, plan_err};
use serde_json::{Map as JsonMap, Value, json};

use super::options::FromAvroOptions;
use super::spark_type::spark_data_type_from_avro;

const SPARK_CATALYST_TYPE_PROP: &str = "spark.sql.catalyst.type";
const SPARK_CATALYST_MAP_KEY_TYPE_PROP: &str = "spark.sql.catalyst.mapKey.type";
/// Avro Java ignores the logical type of a schema that has one of these string properties.
const JAVA_TYPE_PROPS: [&str; 4] = [
    "java-class",
    "java-key-class",
    "java-element-class",
    "avro.java.string",
];
const SPARK_MAX_DECIMAL_PRECISION: usize = 38;
const WRAPPER_RECORD_NAME: &str = "__sail_avro_root";
const NULL_RECORD_NAME: &str = "__sail_avro_null";
const PRIMITIVE_TYPES: [&str; 8] = [
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct PreparedAvroSchema {
    wrapped_schema_json: String,
    pub(super) output_type: DataType,
    pub(super) needs_restore: bool,
}

impl PreparedAvroSchema {
    pub(super) fn prepare(
        writer_json: &str,
        options: &FromAvroOptions,
        session_timezone: &Arc<str>,
    ) -> Result<Self> {
        let mut schema = serde_json::from_str::<Value>(writer_json)
            .map_err(|error| plan_datafusion_err!("invalid Avro schema JSON: {error}"))?;
        if schema.is_array() {
            return plan_err!("from_avro does not support top-level Avro unions yet");
        }

        let mut sanitizer = SchemaSanitizer::default();
        sanitizer.sanitize(&mut schema, None)?;

        // Arrow alone accepts invalid names, duplicate fields, and duplicate enum symbols.
        Schema::parse(schema.clone())
            .map_err(|error| plan_datafusion_err!("invalid Avro schema: {error}"))?;

        let mut wrapped_schema_json = wrap_in_synthetic_root(&schema)?;
        let arrow_schema = build_avro_decoder(&wrapped_schema_json, 1)
            .map_err(|error| plan_datafusion_err!("invalid Avro schema configuration: {error}"))?
            .schema();

        let fields = arrow_schema.flattened_fields();
        if fields
            .iter()
            .any(|field| matches!(field.data_type(), DataType::Union(..)))
        {
            return plan_err!(
                "from_avro only supports nullable unions [\"null\", T]; multi-branch and single-branch unions are not supported yet"
            );
        }

        let output_type = spark_data_type_from_avro(
            arrow_schema.field(0).data_type(),
            options.mode,
            session_timezone,
        )?;
        // Derive the public type from the writer schema before adapting the decoder.
        // Both representations consume exactly the same bytes.
        let needs_restore = fields.iter().any(|field| {
            field.is_nullable()
                || matches!(
                    field.data_type(),
                    DataType::Null | DataType::FixedSizeBinary(0)
                )
        });
        if needs_restore {
            let null_record_name = unused_null_record_name(&schema);
            prepare_decoder_schema(&mut schema, &null_record_name);
            wrapped_schema_json = wrap_in_synthetic_root(&schema)?;
        }
        Ok(Self {
            wrapped_schema_json,
            output_type,
            needs_restore,
        })
    }

    pub(super) fn build_decoder(&self, batch_size: usize) -> Result<Decoder> {
        build_avro_decoder(&self.wrapped_schema_json, batch_size)
    }
}

fn build_avro_decoder(wrapped_schema_json: &str, batch_size: usize) -> Result<Decoder> {
    let mut store = SchemaStore::new_with_type(FingerprintAlgorithm::Id);
    let fingerprint = Fingerprint::Id(1);
    store
        .set(
            fingerprint,
            AvroSchema::new(wrapped_schema_json.to_string()),
        )
        .map_err(|error| exec_datafusion_err!("failed to register Avro schema: {error}"))?;
    Ok(ReaderBuilder::new()
        .with_writer_schema_store(store)
        .with_active_fingerprint(fingerprint)
        .with_decoder_mode(DecoderMode::UnframedDatum)
        .with_batch_size(batch_size.max(1))
        .build_decoder()?)
}

#[derive(Default)]
struct SchemaSanitizer {
    active_records: HashSet<Name>,
}

impl SchemaSanitizer {
    fn check_reference(&self, name: &str, enclosing_namespace: Option<&str>) -> Result<()> {
        if !PRIMITIVE_TYPES.contains(&name) {
            let name = Name::new_with_enclosing_namespace(name, enclosing_namespace)
                .map_err(|error| plan_datafusion_err!("invalid Avro reference: {error}"))?;
            if self.active_records.contains(&name) {
                return plan_err!(
                    "recursive Avro schema detected at record '{name}'; recursive schemas are not supported"
                );
            }
        }
        Ok(())
    }

    fn sanitize(&mut self, value: &mut Value, enclosing_namespace: Option<&str>) -> Result<()> {
        match value {
            Value::String(name) => self.check_reference(name, enclosing_namespace),
            Value::Array(branches) => {
                for branch in branches.iter_mut() {
                    self.sanitize(branch, enclosing_namespace)?;
                    // Arrow recognizes the string form of null when collapsing nullable unions.
                    if is_json_null(branch) {
                        *branch = Value::String("null".to_string());
                    }
                }
                Ok(())
            }
            Value::Object(object) => {
                for property in [SPARK_CATALYST_TYPE_PROP, SPARK_CATALYST_MAP_KEY_TYPE_PROP] {
                    if object.contains_key(property) {
                        return plan_err!(
                            "from_avro does not support Spark schema property '{property}'"
                        );
                    }
                }
                // `arrow-avro` would decode a plain `long` with this property as a timestamp.
                object.remove("arrowTimeUnit");
                let has_java_type = JAVA_TYPE_PROPS
                    .iter()
                    .any(|property| object.get(*property).is_some_and(Value::is_string));
                if has_java_type
                    || object
                        .get("logicalType")
                        .is_some_and(|value| !value.is_string())
                {
                    object.remove("logicalType");
                }

                let type_name = object
                    .get("type")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        plan_datafusion_err!("Avro schema object requires string 'type'")
                    })?
                    .to_string();

                // Spark ignores logicalType on these types, but `apache-avro` can reject it.
                if matches!(type_name.as_str(), "enum" | "array" | "map") {
                    object.remove("logicalType");
                }
                match type_name.as_str() {
                    "record" => self.sanitize_record(object, enclosing_namespace)?,
                    "enum" => {}
                    "fixed" => {
                        let fixed_size = object
                            .get("size")
                            .and_then(Value::as_u64)
                            .map(|size| size as usize);
                        sanitize_logical_type(object, "fixed", fixed_size)?;
                    }
                    "array" => {
                        if let Some(items) = object.get_mut("items") {
                            self.sanitize(items, enclosing_namespace)?;
                        }
                    }
                    "map" => {
                        if let Some(values) = object.get_mut("values") {
                            self.sanitize(values, enclosing_namespace)?;
                        }
                    }
                    primitive if PRIMITIVE_TYPES.contains(&primitive) => {
                        sanitize_logical_type(object, primitive, None)?;
                    }
                    other => self.check_reference(other, enclosing_namespace)?,
                }
                Ok(())
            }
            _ => plan_err!("invalid Avro schema node: expected string, array, or object"),
        }
    }

    fn sanitize_record(
        &mut self,
        record: &mut JsonMap<String, Value>,
        enclosing_namespace: Option<&str>,
    ) -> Result<()> {
        let name = record
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let namespace = record
            .get("namespace")
            .and_then(Value::as_str)
            .or(enclosing_namespace);
        let name = Name::new_with_enclosing_namespace(name, namespace)
            .map_err(|error| plan_datafusion_err!("invalid Avro record name: {error}"))?;
        self.active_records.insert(name.clone());
        if let Some(Value::Array(fields)) = record.get_mut("fields") {
            for field in fields {
                if let Some(field) = field.as_object_mut() {
                    // Unused defaults are not validated by Spark (SPARK-39775).
                    field.remove("default");
                    if let Some(schema) = field.get_mut("type") {
                        self.sanitize(schema, name.namespace())?;
                    }
                }
            }
        }
        self.active_records.remove(&name);
        Ok(())
    }
}

fn sanitize_logical_type(
    object: &mut JsonMap<String, Value>,
    base_type: &str,
    fixed_size: Option<usize>,
) -> Result<()> {
    let Some(logical) = object.get("logicalType").and_then(Value::as_str) else {
        return Ok(());
    };
    match (base_type, logical) {
        ("int", "date")
        | (
            "long",
            "timestamp-millis"
            | "timestamp-micros"
            | "local-timestamp-millis"
            | "local-timestamp-micros"
            | "time-micros",
        ) => {}
        ("long", "custom-decimal") => {
            return plan_err!(
                "from_avro does not support Avro logicalType 'custom-decimal' on long"
            );
        }
        ("bytes" | "fixed", "decimal") => {
            if !validate_spark_decimal(object, fixed_size)? {
                // Invalid Avro decimal attributes fall back to raw bytes/fixed per Avro spec & Spark.
                object.remove("logicalType");
            }
        }
        // Spark maps `string`+`uuid`, `fixed`+`duration`, `int`+`time-millis`, and unknown
        // logical types to their underlying physical types. Spark 3.5–4.2 also read
        // `timestamp-nanos` and `local-timestamp-nanos` as `long`. Spark 4.3 maps them to
        // nanosecond timestamps, which Sail does not support yet.
        _ => {
            object.remove("logicalType");
        }
    }
    Ok(())
}

/// Returns `Ok(true)` if the Avro decimal attributes are valid and within Spark's max precision,
/// `Ok(false)` if invalid per Avro spec (caller should strip `logicalType`), or `Err` if valid
/// per Avro spec but `precision > 38`.
fn validate_spark_decimal(
    object: &JsonMap<String, Value>,
    fixed_size: Option<usize>,
) -> Result<bool> {
    let Some(precision) = object.get("precision").and_then(Value::as_i64) else {
        return Ok(false);
    };
    if precision <= 0 {
        return Ok(false);
    }
    let scale = match object.get("scale") {
        None => 0,
        Some(value) => match value.as_i64() {
            Some(scale) => scale,
            None => return Ok(false),
        },
    };
    if scale < 0 || scale > precision {
        return Ok(false);
    }
    let precision = precision as usize;
    if let Some(size) = fixed_size
        && (size == 0 || precision > max_precision_for_fixed_bytes(size))
    {
        return Ok(false);
    }
    if precision > SPARK_MAX_DECIMAL_PRECISION {
        return plan_err!(
            "from_avro does not support decimal precision {precision} (maximum supported is {SPARK_MAX_DECIMAL_PRECISION})"
        );
    }
    Ok(true)
}

/// The most decimal digits that always fit in a signed integer of `size` bytes, as in Avro Java.
fn max_precision_for_fixed_bytes(size: usize) -> usize {
    (2f64.log10() * (8.0 * size as f64 - 1.0)).floor() as usize
}

fn is_json_null(value: &Value) -> bool {
    match value {
        Value::String(name) => name == "null",
        Value::Object(object) => object.get("type").and_then(Value::as_str) == Some("null"),
        _ => false,
    }
}

/// Extends the name until it occurs nowhere in the schema, so that it cannot redefine a writer type.
fn unused_null_record_name(schema: &Value) -> String {
    let schema_json = schema.to_string();
    let mut name = NULL_RECORD_NAME.to_string();
    while schema_json.contains(&name) {
        name.push('_');
    }
    name
}

/// Arrow 60.2's nullable fast path treats every nonzero tag as branch 1.
/// The equivalent object form of null selects its bounds-checked union decoder.
/// Empty records also consume zero bytes and retain the row count that Arrow
/// loses for zero-size fixed values or rejects for non-nullable null children.
fn prepare_decoder_schema(schema: &mut Value, null_record_name: &str) {
    if is_json_null(schema) {
        *schema = json!({"type": "record", "name": null_record_name, "fields": []});
    } else if let Some(branches) = schema.as_array_mut() {
        for branch in branches {
            if is_json_null(branch) {
                *branch = json!({"type": "null"});
            } else {
                prepare_decoder_schema(branch, null_record_name);
            }
        }
    } else if let Some(object) = schema.as_object_mut() {
        match object.get("type").and_then(Value::as_str) {
            Some("fixed") if object.get("size").and_then(Value::as_u64) == Some(0) => {
                object.insert("type".into(), json!("record"));
                object.insert("fields".into(), json!([]));
                object.remove("size");
            }
            Some("record") => {
                if let Some(Value::Array(fields)) = object.get_mut("fields") {
                    for field in fields {
                        prepare_decoder_schema(&mut field["type"], null_record_name);
                    }
                }
            }
            Some("array") => prepare_decoder_schema(&mut object["items"], null_record_name),
            Some("map") => prepare_decoder_schema(&mut object["values"], null_record_name),
            _ => {}
        }
    }
}

/// Wraps any Avro schema in a 1-field synthetic record with no `"namespace"` key
/// (zero wire framing overhead; enables `arrow-avro` to decode non-record top-level schemas).
fn wrap_in_synthetic_root(inner_schema: &Value) -> Result<String> {
    let wrapped = json!({
        "type": "record",
        "name": WRAPPER_RECORD_NAME,
        "fields": [{ "name": "value", "type": inner_schema }]
    });
    serde_json::to_string(&wrapped)
        .map_err(|error| plan_datafusion_err!("failed to serialize sanitized Avro schema: {error}"))
}
