// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use arrow_schema::{DataType, Fields, Schema as ArrowSchema};
use datafusion_common::{DataFusionError, Result, plan_err};
use object_store::path::Path;
use parquet::arrow::{ARROW_SCHEMA_META_KEY, parquet_to_arrow_schema};
use parquet::basic::{LogicalType, Repetition, Type as PhysicalType};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::schema::types::{SchemaDescriptor, TypePtr};
use parquet::schema::visitor::TypeVisitor;
use sail_common_datafusion::schema_evolution::struct_field_id;
use sail_common_datafusion::variant::VARIANT_METADATA_FIELD_NAME;
use serde_json::Value;

use crate::spec::{NestedField, PrimitiveType, Schema, StructType, Type};

pub(super) struct ImportSchema {
    iceberg: Schema,
}

impl ImportSchema {
    pub(super) fn new(schema: &Schema) -> Self {
        Self {
            iceberg: schema.clone(),
        }
    }

    pub(super) fn validate_parquet(&self, actual: &SchemaDescriptor, path: &Path) -> Result<()> {
        let arrow = parquet_to_arrow_schema(actual, None)?;
        if has_physical_ids(actual.root_schema()) {
            ParquetIds::Validate(path)
                .fields(actual.root_schema(), Some(self.iceberg.as_struct()))?;
        }
        validate_struct_names(arrow.fields(), self.iceberg.as_struct(), path, "Parquet")
    }

    pub(super) fn validate_avro(
        &self,
        header: &[u8],
        arrow: &ArrowSchema,
        path: &Path,
    ) -> Result<()> {
        self.validate_avro_ids(header, path)?;
        validate_struct_names(arrow.fields(), self.iceberg.as_struct(), path, "Avro")
    }

    fn validate_avro_ids(&self, header: &[u8], path: &Path) -> Result<()> {
        let schema: Value = serde_json::from_slice(header)
            .map_err(|e| DataFusionError::Plan(format!("Invalid Avro schema in {path}: {e}")))?;
        let mut ids = AvroIds::default();
        ids.visit(&schema, "");
        if ids.fields.iter().any(|(_, id)| id.is_some()) {
            if ids.named_reference {
                return plan_err!(
                    "Cannot verify Avro field IDs in a named type reference in {path}"
                );
            }
            for (name, id) in ids.fields {
                let expected = self.avro_field_id(&name);
                if expected.is_none() || expected.map(i64::from) != id.and_then(Value::as_i64) {
                    return plan_err!("Incompatible Avro field ID for {name} in {path}");
                }
            }
        }
        Ok(())
    }

    fn avro_field_id(&self, path: &str) -> Option<i32> {
        // Avro identifiers cannot contain dots. Follow each structural component,
        // including elements of nested lists and both sides of maps.
        let mut parts = path.split('.');
        let mut field = self.iceberg.as_struct().field_by_name(parts.next()?)?;
        for part in parts {
            field = match field.field_type.as_ref() {
                Type::Struct(s) => s.field_by_name(part)?,
                Type::List(list) if part == "element" => &list.element_field,
                Type::Map(map) if part == "key" => &map.key_field,
                Type::Map(map) if part == "value" => &map.value_field,
                _ => return None,
            };
        }
        Some(field.id)
    }
}

fn has_physical_ids(field: &parquet::schema::types::Type) -> bool {
    field.get_basic_info().has_id()
        || (field.is_group()
            && field
                .get_fields()
                .iter()
                .any(|child| has_physical_ids(child)))
}

/// A field ID identifies a column only within the matching parent. The reader
/// materializes missing parents as null even if another subtree reuses a leaf ID.
pub(super) fn parquet_field_ids(
    file: &parquet::file::metadata::FileMetaData,
    target: &Schema,
    aliases: &HashMap<i32, Vec<String>>,
) -> Result<Vec<Option<i32>>> {
    let actual = file.schema_descr();
    // The Arrow reader also recognizes field IDs embedded in ARROW:schema.
    // If these change the identities, a reader may select a different column
    // than Iceberg. No per-column statistics are portable for that mapping.
    if let Some(kv) = file.key_value_metadata()
        && kv.iter().any(|entry| entry.key == ARROW_SCHEMA_META_KEY)
    {
        let physical = parquet_to_arrow_schema(actual, None)?;
        let embedded = parquet_to_arrow_schema(actual, Some(kv))?;
        if physical
            .flattened_fields()
            .into_iter()
            .map(struct_field_id)
            .ne(embedded.flattened_fields().into_iter().map(struct_field_id))
        {
            return Ok(vec![None; actual.num_columns()]);
        }
    }
    let mut ids = Vec::with_capacity(actual.num_columns());
    ParquetIds::Metrics {
        aliases: (!has_physical_ids(actual.root_schema())).then_some(aliases),
        ids: &mut ids,
    }
    .fields(actual.root_schema(), Some(target.as_struct()))?;
    Ok(ids)
}

// The Parquet visitor unwraps both standard and legacy LIST encodings. Read
// IDs from the physical element: Arrow can synthesize a legacy element without its ID.
enum ParquetIds<'a> {
    Validate(&'a Path),
    Metrics {
        aliases: Option<&'a HashMap<i32, Vec<String>>>,
        ids: &'a mut Vec<Option<i32>>,
    },
}

impl ParquetIds<'_> {
    fn fields(
        &mut self,
        group: &parquet::schema::types::Type,
        expected: Option<&StructType>,
    ) -> ParquetResult<()> {
        // Build the reverse name index in the scope of this struct. A name can
        // occur under several parents, and aliases may contain literal dots.
        let mut names = HashMap::new();
        if let (
            Self::Metrics {
                aliases: Some(aliases),
                ..
            },
            Some(expected),
        ) = (&*self, expected)
        {
            let aliases = *aliases;
            for field in expected.fields() {
                if let Some(aliases) = aliases.get(&field.id) {
                    for alias in aliases {
                        if names.insert(alias.as_str(), field.as_ref()).is_some() {
                            return Err(ParquetError::General(format!(
                                "Ambiguous Iceberg name mapping for '{alias}'"
                            )));
                        }
                    }
                }
            }
        }
        for child in group.get_fields() {
            let field = expected.and_then(|s| match self {
                Self::Validate(_) => s.field_by_name(child.name()).map(AsRef::as_ref),
                Self::Metrics {
                    aliases: Some(_), ..
                } => names.get(child.name()).copied(),
                Self::Metrics { aliases: None, .. } => {
                    let info = child.get_basic_info();
                    info.has_id()
                        .then(|| info.id())
                        .and_then(|id| s.field_by_id(id))
                        .map(AsRef::as_ref)
                }
            });
            self.field(child, field)?;
        }
        Ok(())
    }

    fn field(&mut self, actual: &TypePtr, mut expected: Option<&NestedField>) -> ParquetResult<()> {
        let info = actual.get_basic_info();
        if info.has_id().then(|| info.id()) != expected.map(|f| f.id) {
            match self {
                Self::Validate(path) => {
                    return Err(ParquetError::General(format!(
                        "Incompatible Parquet field ID for {} in {path}",
                        actual.name(),
                    )));
                }
                Self::Metrics { aliases: None, .. } => expected = None,
                Self::Metrics {
                    aliases: Some(_), ..
                } => {}
            }
        }
        // A Variant is a single Iceberg field. Its required metadata leaf
        // carries the parent nulls, including when the value is shredded.
        if matches!(self, Self::Metrics { .. })
            && let Some(field) = expected
            && matches!(
                field.field_type.as_ref(),
                Type::Primitive(PrimitiveType::Variant)
            )
            && matches!(info.logical_type_ref(), Some(LogicalType::Variant(_)))
            && actual.is_group()
        {
            for child in actual.get_fields() {
                if child.name() == VARIANT_METADATA_FIELD_NAME
                    && child.is_primitive()
                    && child.get_physical_type() == PhysicalType::BYTE_ARRAY
                    && child.get_basic_info().repetition() == Repetition::REQUIRED
                    && let Self::Metrics { ids, .. } = self
                {
                    ids.push(Some(field.id));
                } else {
                    self.field(child, None)?;
                }
            }
            return Ok(());
        }
        if actual.is_primitive()
            && let Self::Metrics { ids, .. } = self
        {
            ids.push(
                expected
                    .filter(|f| {
                        !matches!(
                            f.field_type.as_ref(),
                            Type::Primitive(PrimitiveType::Variant)
                        )
                    })
                    .map(|f| f.id),
            );
        }
        self.dispatch(actual.clone(), expected.map(|f| f.field_type.as_ref()))
    }
}

impl TypeVisitor<(), Option<&Type>> for ParquetIds<'_> {
    fn visit_primitive(&mut self, _: TypePtr, _: Option<&Type>) -> ParquetResult<()> {
        Ok(())
    }

    fn visit_struct(&mut self, group: TypePtr, expected: Option<&Type>) -> ParquetResult<()> {
        let expected = match expected {
            Some(Type::Struct(s)) => Some(s),
            _ => None,
        };
        self.fields(&group, expected)
    }

    fn visit_list_with_item(
        &mut self,
        _: TypePtr,
        item: TypePtr,
        expected: Option<&Type>,
    ) -> ParquetResult<()> {
        let element = match expected {
            Some(Type::List(list)) => Some(list.element_field.as_ref()),
            _ => None,
        };
        self.field(&item, element)
    }

    fn visit_map(&mut self, group: TypePtr, expected: Option<&Type>) -> ParquetResult<()> {
        let [entries] = group.get_fields() else {
            return self.visit_list(group, expected);
        };
        if !entries.is_group() {
            return self.visit_list(group, expected);
        }
        let [key, value] = entries.get_fields() else {
            // Arrow exposes a key-only Parquet map as a list.
            return self.visit_list(group, expected);
        };
        let map = match expected {
            Some(Type::Map(map)) => Some(map),
            _ => None,
        };
        self.field(key, map.map(|m| m.key_field.as_ref()))?;
        self.field(value, map.map(|m| m.value_field.as_ref()))
    }
}

fn validate_struct_names(
    actual: &Fields,
    expected: &StructType,
    path: &Path,
    format: &str,
) -> Result<()> {
    for field in actual {
        if let Some(target) = expected.field_by_name(field.name()) {
            validate_nested_names(field.data_type(), &target.field_type, path, format)?;
        } else if let Some(target) = expected
            .fields()
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(field.name()))
        {
            return plan_err!(
                "{format} field name {} differs in case from {} in {path}",
                field.name(),
                target.name
            );
        }
    }
    Ok(())
}

fn validate_nested_names(
    actual: &DataType,
    expected: &Type,
    path: &Path,
    format: &str,
) -> Result<()> {
    match (actual, expected) {
        (DataType::Struct(fields), Type::Struct(s)) => {
            validate_struct_names(fields, s, path, format)
        }
        (
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _),
            Type::List(list),
        ) => validate_nested_names(f.data_type(), &list.element_field.field_type, path, format),
        (DataType::Map(entries, _), Type::Map(map)) => {
            if let DataType::Struct(pair) = entries.data_type() {
                validate_nested_names(
                    pair[0].data_type(),
                    &map.key_field.field_type,
                    path,
                    format,
                )?;
                validate_nested_names(
                    pair[1].data_type(),
                    &map.value_field.field_type,
                    path,
                    format,
                )?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[derive(Default)]
struct AvroIds<'a> {
    fields: Vec<(String, Option<&'a Value>)>,
    named_reference: bool,
}

impl<'a> AvroIds<'a> {
    fn visit(&mut self, schema: &'a Value, parent: &str) {
        let child = |name: &str| {
            if parent.is_empty() {
                name.to_owned()
            } else {
                format!("{parent}.{name}")
            }
        };
        match schema {
            Value::Array(branches) => {
                for branch in branches {
                    self.visit(branch, parent);
                }
            }
            Value::Object(node) => match node.get("type").and_then(Value::as_str) {
                Some("record") => {
                    if let Some(fields) = schema["fields"].as_array() {
                        for field in fields {
                            if let Some(name) = field["name"].as_str() {
                                let name = child(name);
                                self.fields.push((name.clone(), field.get("field-id")));
                                self.visit(&field["type"], &name);
                            }
                        }
                    }
                }
                Some("array") if schema["logicalType"] == "map" => {
                    self.visit(&schema["items"], parent)
                }
                Some("array") => {
                    let element = child("element");
                    self.fields.push((element.clone(), node.get("element-id")));
                    self.visit(&schema["items"], &element);
                }
                Some("map") => {
                    self.fields.push((child("key"), node.get("key-id")));
                    let value = child("value");
                    self.fields.push((value.clone(), node.get("value-id")));
                    self.visit(&schema["values"], &value);
                }
                Some("enum" | "fixed") => {}
                _ => self.visit(&schema["type"], parent),
            },
            Value::String(name) => {
                self.named_reference |= !matches!(
                    name.as_str(),
                    "null" | "boolean" | "int" | "long" | "float" | "double" | "bytes" | "string"
                );
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn parquet_collection_ids_follow_logical_roles() -> Result<(), Box<dyn std::error::Error>> {
        use parquet::schema::parser::parse_message_type;

        let target = ImportSchema::new(&serde_json::from_value(json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "xs", "required": false, "type": {
                    "type": "list", "element-id": 3, "element-required": true, "element": "long"
                }},
                {"id": 2, "name": "m", "required": false, "type": {
                    "type": "map", "key-id": 4, "key": "long", "value-id": 5, "value": "long", "value-required": false
                }}
            ]
        }))?);
        let path = Path::from("part.parquet");
        for element in [
            "repeated int64 item = 3;",
            "repeated group bag { required int64 element = 3; }",
        ] {
            let message = format!(
                "message row {{
                optional group xs (LIST) = 1 {{ {element} }}
                optional group m (MAP) = 2 {{ repeated group pairs {{
                    required int64 k = 4; optional int64 v = 5;
                }} }}
            }}"
            );
            for (physical, valid) in [
                (message.clone(), true),
                (message.replace("= 3;", "= 8;"), false),
                (
                    message.replace("k = 4", "k = 5").replace("v = 5", "v = 4"),
                    false,
                ),
            ] {
                let schema = SchemaDescriptor::new(parse_message_type(&physical)?.into());
                assert_eq!(
                    target.validate_parquet(&schema, &path).is_ok(),
                    valid,
                    "{physical}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn validate_avro_collection_ids() -> Result<(), Box<dyn std::error::Error>> {
        let target = ImportSchema::new(&serde_json::from_value(json!({
            "type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "m", "required": false, "type": {
                "type": "map", "key-id": 2, "key": "string", "value-id": 3, "value-required": false,
                "value": {"type": "list", "element-id": 4, "element-required": false,
                    "element": {"type": "struct", "fields": [
                        {"id": 5, "name": "x", "type": "long", "required": true}
                    ]}}
            }}]
        }))?);
        let writer = json!({"type": "record", "name": "row", "fields": [
            {"name": "m", "field-id": 1, "type": ["null", {
                "type": "map", "key-id": 2, "value-id": 3, "values": {
                    "type": "array", "element-id": 4, "items": {
                        "type": "record", "name": "item", "fields": [{"name": "x", "type": "long", "field-id": 5}]
                    }
                }
            }]}
        ]});
        let path = Path::from("part.avro");
        target.validate_avro_ids(&serde_json::to_vec(&writer)?, &path)?;
        for attribute in [
            "/fields/0/type/1/key-id",
            "/fields/0/type/1/value-id",
            "/fields/0/type/1/values/element-id",
            "/fields/0/type/1/values/items/fields/0/field-id",
        ] {
            let mut invalid = writer.clone();
            *invalid
                .pointer_mut(attribute)
                .ok_or("missing fixture field")? = json!(9);
            assert!(
                target
                    .validate_avro_ids(&serde_json::to_vec(&invalid)?, &path)
                    .is_err()
            );
        }
        Ok(())
    }
}
