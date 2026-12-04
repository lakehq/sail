// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/iceberg-rust/blob/dc349284a4204c1a56af47fb3177ace6f9e899a0/crates/iceberg/src/spec/schema/mod.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/iceberg-rust/blob/dc349284a4204c1a56af47fb3177ace6f9e899a0/NOTICE

use std::collections::{HashMap, HashSet};
use std::fmt::{Display, Formatter};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::spec::types::{NestedFieldRef, PrimitiveType, StructType, Type};

pub mod utils;
mod visitor;

pub use utils::*;

use crate::schema::visitor::{SchemaVisitor, visit_struct};
use crate::{ListType, MapType};

/// Type alias for schema id.
pub type SchemaId = i32;
/// Reference to [`Schema`].
pub type SchemaRef = Arc<Schema>;
/// Default schema id.
pub const DEFAULT_SCHEMA_ID: SchemaId = 0;

/// Defines schema in iceberg.
#[derive(Debug, Serialize, Clone)]
pub struct Schema {
    #[serde(rename = "type")]
    schema_type: String,
    #[serde(rename = "schema-id")]
    schema_id: SchemaId,
    #[serde(rename = "fields")]
    fields: Vec<NestedFieldRef>,
    #[serde(
        rename = "identifier-field-ids",
        skip_serializing_if = "Option::is_none"
    )]
    identifier_field_ids: Option<Vec<i32>>,

    // Internal indexes (not serialized)
    #[serde(skip)]
    struct_type: StructType,
    #[serde(skip)]
    highest_field_id: i32,
    #[serde(skip)]
    id_to_field: HashMap<i32, NestedFieldRef>,
    #[serde(skip)]
    name_to_id: HashMap<String, i32>,
    #[serde(skip)]
    id_to_name: HashMap<i32, String>,
}

impl PartialEq for Schema {
    fn eq(&self, other: &Self) -> bool {
        self.schema_id == other.schema_id
            && self.fields == other.fields
            && self.identifier_field_ids == other.identifier_field_ids
    }
}

impl Eq for Schema {}

#[derive(Deserialize)]
struct SchemaData {
    #[serde(rename = "type")]
    schema_type: String,
    #[serde(rename = "schema-id")]
    schema_id: SchemaId,
    #[serde(rename = "fields")]
    fields: Vec<NestedFieldRef>,
    #[serde(rename = "identifier-field-ids")]
    identifier_field_ids: Option<Vec<i32>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SchemaEnum {
    V1(SchemaData),
    V2(SchemaData),
}

impl<'de> Deserialize<'de> for Schema {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let data = match SchemaEnum::deserialize(deserializer)? {
            SchemaEnum::V1(d) | SchemaEnum::V2(d) => d,
        };

        let struct_type = StructType::new(data.fields.clone());
        let mut id_to_field = HashMap::new();
        SchemaBuilder::index_fields_recursive(struct_type.fields(), &mut id_to_field);

        let mut name_to_id = HashMap::new();
        let mut id_to_name = HashMap::new();
        SchemaBuilder::index_names_recursive(
            struct_type.fields(),
            "",
            &mut name_to_id,
            &mut id_to_name,
        );

        let highest_field_id = id_to_field.keys().max().cloned().unwrap_or(0);

        Ok(Schema {
            schema_type: data.schema_type,
            schema_id: data.schema_id,
            fields: data.fields,
            identifier_field_ids: data.identifier_field_ids,
            struct_type,
            highest_field_id,
            id_to_field,
            name_to_id,
            id_to_name,
        })
    }
}

/// Schema builder.
#[derive(Debug)]
pub struct SchemaBuilder {
    schema_id: i32,
    fields: Vec<NestedFieldRef>,
    identifier_field_ids: HashSet<i32>,
}

impl SchemaBuilder {
    /// Add fields to schema builder.
    pub fn with_fields(mut self, fields: impl IntoIterator<Item = NestedFieldRef>) -> Self {
        self.fields.extend(fields);
        self
    }

    /// Set schema id.
    pub fn with_schema_id(mut self, schema_id: i32) -> Self {
        self.schema_id = schema_id;
        self
    }

    /// Set identifier field ids.
    pub fn with_identifier_field_ids(mut self, ids: impl IntoIterator<Item = i32>) -> Self {
        self.identifier_field_ids.extend(ids);
        self
    }

    /// Builds the schema.
    pub fn build(self) -> Result<Schema, String> {
        let struct_type = StructType::new(self.fields.clone());
        let id_to_field = Self::build_id_to_field_index(&struct_type);

        self.validate_identifier_ids(&struct_type, &id_to_field)?;

        let (name_to_id, id_to_name) = Self::build_name_indexes(&struct_type);
        let highest_field_id = id_to_field.keys().max().cloned().unwrap_or(0);

        let identifier_field_ids = if self.identifier_field_ids.is_empty() {
            None
        } else {
            Some(self.identifier_field_ids.into_iter().collect())
        };

        Ok(Schema {
            schema_type: "struct".to_string(),
            schema_id: self.schema_id,
            fields: self.fields,
            identifier_field_ids,
            struct_type,
            highest_field_id,
            id_to_field,
            name_to_id,
            id_to_name,
        })
    }

    pub fn build_id_to_field_index(struct_type: &StructType) -> HashMap<i32, NestedFieldRef> {
        let mut id_to_field = HashMap::new();
        Self::index_fields_recursive(struct_type.fields(), &mut id_to_field);
        id_to_field
    }

    fn index_fields_recursive(
        fields: &[NestedFieldRef],
        id_to_field: &mut HashMap<i32, NestedFieldRef>,
    ) {
        for field in fields {
            id_to_field.insert(field.id, field.clone());

            match field.field_type.as_ref() {
                Type::Struct(struct_type) => {
                    Self::index_fields_recursive(struct_type.fields(), id_to_field);
                }
                Type::List(list_type) => {
                    Self::index_fields_recursive(
                        std::slice::from_ref(&list_type.element_field),
                        id_to_field,
                    );
                }
                Type::Map(map_type) => {
                    Self::index_fields_recursive(
                        &[map_type.key_field.clone(), map_type.value_field.clone()],
                        id_to_field,
                    );
                }
                _ => {}
            }
        }
    }

    pub fn build_name_indexes(
        struct_type: &StructType,
    ) -> (HashMap<String, i32>, HashMap<i32, String>) {
        let mut name_to_id = HashMap::new();
        let mut id_to_name = HashMap::new();
        Self::index_names_recursive(struct_type.fields(), "", &mut name_to_id, &mut id_to_name);
        (name_to_id, id_to_name)
    }

    fn index_names_recursive(
        fields: &[NestedFieldRef],
        prefix: &str,
        name_to_id: &mut HashMap<String, i32>,
        id_to_name: &mut HashMap<i32, String>,
    ) {
        for field in fields {
            let full_name = if prefix.is_empty() {
                field.name.clone()
            } else {
                format!("{}.{}", prefix, field.name)
            };

            name_to_id.insert(full_name.clone(), field.id);
            id_to_name.insert(field.id, full_name.clone());

            match field.field_type.as_ref() {
                Type::Struct(struct_type) => {
                    Self::index_names_recursive(
                        struct_type.fields(),
                        &full_name,
                        name_to_id,
                        id_to_name,
                    );
                }
                Type::List(list_type) => {
                    let element_name = format!("{}.element", full_name);
                    name_to_id.insert(element_name.clone(), list_type.element_field.id);
                    id_to_name.insert(list_type.element_field.id, element_name);

                    if let Type::Struct(struct_type) = list_type.element_field.field_type.as_ref() {
                        Self::index_names_recursive(
                            struct_type.fields(),
                            &full_name,
                            name_to_id,
                            id_to_name,
                        );
                    }
                }
                Type::Map(map_type) => {
                    let key_name = format!("{}.key", full_name);
                    let value_name = format!("{}.value", full_name);

                    name_to_id.insert(key_name.clone(), map_type.key_field.id);
                    id_to_name.insert(map_type.key_field.id, key_name);

                    name_to_id.insert(value_name.clone(), map_type.value_field.id);
                    id_to_name.insert(map_type.value_field.id, value_name.clone());

                    if let Type::Struct(struct_type) = map_type.value_field.field_type.as_ref() {
                        Self::index_names_recursive(
                            struct_type.fields(),
                            &value_name,
                            name_to_id,
                            id_to_name,
                        );
                    }
                }
                _ => {}
            }
        }
    }

    /// According to [the spec](https://iceberg.apache.org/spec/#identifier-fields),
    /// the identifier fields must meet the following requirements:
    /// - Optional, Float, and Double fields can't be used as identifier fields.
    /// - Identifier fields may be nested in structs but can't be nested within maps or lists.
    /// - A nested field can't be used as an identifier field if it is nested in an optional struct,
    ///   to avoid null values in identifiers.
    fn validate_identifier_ids(
        &self,
        struct_type: &StructType,
        id_to_field: &HashMap<i32, NestedFieldRef>,
    ) -> Result<(), String> {
        let id_to_parent = index_parents(struct_type)?;
        for identifier_field_id in &self.identifier_field_ids {
            let field = id_to_field.get(identifier_field_id).ok_or_else(|| {
                format!("Cannot add identifier field {identifier_field_id}: field does not exist")
            })?;

            if !field.required {
                return Err(format!(
                    "Cannot add identifier field: {} is an optional field",
                    field.name
                ));
            }

            if let Type::Primitive(p) = field.field_type.as_ref() {
                if matches!(p, PrimitiveType::Double | PrimitiveType::Float) {
                    return Err(format!(
                        "Cannot add identifier field {}: cannot be a float or double type",
                        field.name
                    ));
                }
            } else {
                return Err(format!(
                    "Cannot add field {} as an identifier field: not a primitive type field",
                    field.name
                ));
            }

            let mut cur_field_id = *identifier_field_id;
            while let Some(parent) = id_to_parent.get(&cur_field_id) {
                let parent_field = id_to_field.get(parent).ok_or_else(|| {
                    format!(
                        "Cannot validate identifier field {}: parent field with id {parent} not found",
                        field.name
                    )
                })?;
                if !parent_field.field_type.is_struct() {
                    return Err(format!(
                        "Cannot add field {} as an identifier field: must not be nested in {parent_field:?}",
                        field.name,
                    ));
                }
                if !parent_field.required {
                    return Err(format!(
                        "Cannot add field {} as an identifier field: must not be nested in an optional field {parent_field}",
                        field.name
                    ));
                }
                cur_field_id = *parent;
            }
        }

        Ok(())
    }
}

impl Schema {
    /// Create a schema builder.
    pub fn builder() -> SchemaBuilder {
        SchemaBuilder {
            schema_id: DEFAULT_SCHEMA_ID,
            fields: vec![],
            identifier_field_ids: HashSet::default(),
        }
    }

    /// Get field by field id.
    pub fn field_by_id(&self, field_id: i32) -> Option<&NestedFieldRef> {
        self.id_to_field.get(&field_id)
    }

    /// Resolve a row-level field path without traversing lists or maps.
    pub fn field_path_by_id(&self, field_id: i32) -> Option<Vec<NestedFieldRef>> {
        fn find_path(fields: &[NestedFieldRef], id: i32) -> Option<Vec<NestedFieldRef>> {
            for field in fields {
                if field.id == id {
                    return Some(vec![field.clone()]);
                }
                if let Type::Struct(children) = field.field_type.as_ref()
                    && let Some(mut path) = find_path(children.fields(), id)
                {
                    path.insert(0, field.clone());
                    return Some(path);
                }
            }
            None
        }
        find_path(self.fields(), field_id)
    }

    /// Get field by structured path segments without flattening dots in field names.
    pub fn field_by_path(&self, path: &[String]) -> Option<&NestedFieldRef> {
        let [first, rest @ ..] = path else {
            return None;
        };
        let mut current = self.fields.iter().find(|f| f.name == *first)?;
        for part in rest {
            let Type::Struct(children) = current.field_type.as_ref() else {
                return None;
            };
            current = children.fields().iter().find(|f| f.name == *part)?;
        }
        Some(current)
    }

    /// Get field id by structured path segments.
    pub fn field_id_by_path(&self, path: &[String]) -> Option<i32> {
        self.field_by_path(path).map(|f| f.id)
    }

    /// Resolve a field id using `path` when non-empty, falling back to `fallback_name` otherwise.
    pub fn resolve_field_id(&self, path: &[String], fallback_name: &str) -> Option<i32> {
        if path.is_empty() {
            self.field_id_by_name(fallback_name)
        } else {
            self.field_id_by_path(path)
        }
    }

    /// Resolve a field using `path` when non-empty, falling back to `fallback_name` otherwise.
    pub fn resolve_field(&self, path: &[String], fallback_name: &str) -> Option<&NestedFieldRef> {
        if path.is_empty() {
            self.field_by_name(fallback_name)
        } else {
            self.field_by_path(path)
        }
    }

    pub(crate) fn field_by_path_case_insensitive(
        &self,
        path: &[String],
    ) -> Result<Option<&NestedFieldRef>, String> {
        let [first, rest @ ..] = path else {
            return Ok(None);
        };
        let display = path.join(".");
        let first_lower = first.to_lowercase();
        let mut matches = self
            .fields
            .iter()
            .filter(|f| f.name.to_lowercase() == first_lower);
        let Some(mut current) = matches.next() else {
            return Ok(None);
        };
        if matches.next().is_some() {
            return Err(format!("Ambiguous column '{display}'"));
        }
        for part in rest {
            let Type::Struct(children) = current.field_type.as_ref() else {
                return Ok(None);
            };
            let part_lower = part.to_lowercase();
            let mut child_matches = children
                .fields()
                .iter()
                .filter(|f| f.name.to_lowercase() == part_lower);
            let Some(child) = child_matches.next() else {
                return Ok(None);
            };
            if child_matches.next().is_some() {
                return Err(format!("Ambiguous column '{display}'"));
            }
            current = child;
        }
        Ok(Some(current))
    }

    /// Get field by field name.
    pub fn field_by_name(&self, field_name: &str) -> Option<&NestedFieldRef> {
        self.name_to_id
            .get(field_name)
            .and_then(|id| self.field_by_id(*id))
    }

    /// Returns [`highest_field_id`].
    #[inline]
    pub fn highest_field_id(&self) -> i32 {
        self.highest_field_id
    }

    /// Returns [`schema_id`].
    #[inline]
    pub fn schema_id(&self) -> SchemaId {
        self.schema_id
    }

    /// Returns the struct type representation of this schema.
    pub fn as_struct(&self) -> &StructType {
        &self.struct_type
    }

    /// Returns [`identifier_field_ids`].
    pub fn identifier_field_ids(&self) -> impl ExactSizeIterator<Item = i32> + '_ {
        self.identifier_field_ids
            .as_ref()
            .map(|ids| ids.iter().copied())
            .unwrap_or_else(|| [].iter().copied())
            .collect::<Vec<_>>()
            .into_iter()
    }

    /// Get field id by full name.
    pub fn field_id_by_name(&self, name: &str) -> Option<i32> {
        self.name_to_id.get(name).copied()
    }

    /// Get full name by field id.
    pub fn name_by_field_id(&self, field_id: i32) -> Option<&str> {
        self.id_to_name.get(&field_id).map(String::as_str)
    }

    /// Get all fields in the schema.
    pub fn fields(&self) -> &[NestedFieldRef] {
        &self.fields
    }
}

impl Display for Schema {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "table {{")?;
        for field in &self.fields {
            writeln!(f, "  {}", field)?;
        }
        writeln!(f, "}}")
    }
}

/// Creates a field id to parent field id map.
pub fn index_parents(r#struct: &StructType) -> Result<HashMap<i32, i32>, String> {
    struct IndexByParent {
        parents: Vec<i32>,
        result: HashMap<i32, i32>,
    }

    impl SchemaVisitor for IndexByParent {
        type T = ();

        fn before_struct_field(&mut self, field: &NestedFieldRef) -> Result<(), String> {
            if let Some(parent) = self.parents.last().copied() {
                self.result.insert(field.id, parent);
            }
            self.parents.push(field.id);
            Ok(())
        }

        fn after_struct_field(&mut self, _field: &NestedFieldRef) -> Result<(), String> {
            self.parents.pop();
            Ok(())
        }

        fn before_list_element(&mut self, field: &NestedFieldRef) -> Result<(), String> {
            if let Some(parent) = self.parents.last().copied() {
                self.result.insert(field.id, parent);
            }
            self.parents.push(field.id);
            Ok(())
        }

        fn after_list_element(&mut self, _field: &NestedFieldRef) -> Result<(), String> {
            self.parents.pop();
            Ok(())
        }

        fn before_map_key(&mut self, field: &NestedFieldRef) -> Result<(), String> {
            if let Some(parent) = self.parents.last().copied() {
                self.result.insert(field.id, parent);
            }
            self.parents.push(field.id);
            Ok(())
        }

        fn after_map_key(&mut self, _field: &NestedFieldRef) -> Result<(), String> {
            self.parents.pop();
            Ok(())
        }

        fn before_map_value(&mut self, field: &NestedFieldRef) -> Result<(), String> {
            if let Some(parent) = self.parents.last().copied() {
                self.result.insert(field.id, parent);
            }
            self.parents.push(field.id);
            Ok(())
        }

        fn after_map_value(&mut self, _field: &NestedFieldRef) -> Result<(), String> {
            self.parents.pop();
            Ok(())
        }

        fn schema(&mut self, _schema: &Schema, _value: Self::T) -> Result<Self::T, String> {
            Ok(())
        }

        fn field(&mut self, _field: &NestedFieldRef, _value: Self::T) -> Result<Self::T, String> {
            Ok(())
        }

        fn r#struct(
            &mut self,
            _struct: &StructType,
            _results: Vec<Self::T>,
        ) -> Result<Self::T, String> {
            Ok(())
        }

        fn list(&mut self, _list: &ListType, _value: Self::T) -> Result<Self::T, String> {
            Ok(())
        }

        fn map(
            &mut self,
            _map: &MapType,
            _key_value: Self::T,
            _value: Self::T,
        ) -> Result<Self::T, String> {
            Ok(())
        }

        fn primitive(&mut self, _p: &PrimitiveType) -> Result<Self::T, String> {
            Ok(())
        }
    }

    let mut index = IndexByParent {
        parents: vec![],
        result: HashMap::new(),
    };
    visit_struct(r#struct, &mut index)?;
    Ok(index.result)
}
