// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use proc_macro2::TokenStream;
use quote::quote;

use super::core::{OpenApiGenerator, component_name};
use super::operation::collect_operations;
use crate::error::{BuildError, BuildResult};
use crate::openapi::spec::{AdditionalProperties, MaybeRef, Schema, SchemaReference, SchemaType};
use crate::openapi::utils::docs::doc_attrs;
use crate::openapi::utils::name::{RustName, type_name, value_name};
use crate::openapi::utils::types::{RustType, TypePosition};

impl<'a> OpenApiGenerator<'a> {
    pub(super) fn schema_definitions(&self) -> BuildResult<Vec<SchemaDefinition>> {
        let reachable = self.reachable_schemas()?;
        for name in &self.config.open_enums {
            if !self.openapi.components.schemas.contains_key(name) {
                return Err(BuildError::InvalidInput(format!(
                    "unknown open enum schema: {name}"
                )));
            }
            if self.config.excluded_schemas.contains(name) {
                return Err(BuildError::InvalidInput(format!(
                    "open enum schema cannot also be excluded: {name}"
                )));
            }
            if !reachable.contains(name) {
                return Err(BuildError::InvalidInput(format!(
                    "open enum schema is not reachable from included operations: {name}"
                )));
            }
        }
        self.openapi
            .components
            .schemas
            .iter()
            .filter(|(name, _)| {
                reachable.contains(name.as_str())
                    && !self.config.excluded_schemas.contains(name.as_str())
            })
            .map(|(name, schema)| self.schema_definition(name, schema))
            .collect()
    }

    /// Computes all component schema names reachable from non-excluded operations.
    ///
    /// References are traversed *through* `excluded_schemas` so helper schemas referenced by
    /// handwritten replacements (such as `ScanReport` / `CommitReport` via `ReportMetricsRequest`)
    /// are preserved.
    fn reachable_schemas(&self) -> BuildResult<BTreeSet<String>> {
        let mut visited = BTreeSet::new();
        for item in self.openapi.paths.values() {
            let item = self.resolve_path_item(item)?;
            for (_, operation) in collect_operations(item) {
                if let Some(operation_id) = operation.operation_id.as_deref()
                    && self.config.excluded_operations.contains(operation_id)
                {
                    continue;
                }
                for parameter in item.parameters.iter().chain(operation.parameters.iter()) {
                    let parameter = self.resolve_parameter(parameter)?;
                    if let Some(schema) = &parameter.schema {
                        self.visit_schema_maybe_ref(schema, &mut visited)?;
                    }
                }
                if let Some(body) = &operation.request_body {
                    let body = self.resolve_request_body(body)?;
                    for media in body.content.values() {
                        if let Some(schema) = &media.schema {
                            self.visit_schema_maybe_ref(schema, &mut visited)?;
                        }
                    }
                }
                for response in operation.responses.values() {
                    let response = self.resolve_response(response)?;
                    for media in response.content.values() {
                        if let Some(schema) = &media.schema {
                            self.visit_schema_maybe_ref(schema, &mut visited)?;
                        }
                    }
                }
            }
        }
        Ok(visited)
    }

    fn visit_schema_ref_str(
        &self,
        reference: &str,
        visited: &mut BTreeSet<String>,
    ) -> BuildResult<()> {
        let name = component_name(reference, "schemas")?;
        if !visited.insert(name.to_owned()) {
            return Ok(());
        }
        let target =
            self.openapi.components.schemas.get(name).ok_or_else(|| {
                BuildError::InvalidInput(format!("unknown schema reference: {name}"))
            })?;
        self.visit_schema_maybe_ref(target, visited)
    }

    fn visit_schema_maybe_ref(
        &self,
        schema: &MaybeRef<Schema, SchemaReference>,
        visited: &mut BTreeSet<String>,
    ) -> BuildResult<()> {
        match schema {
            MaybeRef::Ref(reference) => self.visit_schema_ref_str(&reference.reference, visited),
            MaybeRef::Value(schema) => {
                if let Some(items) = &schema.items {
                    self.visit_schema_maybe_ref(items, visited)?;
                }
                if let Some(AdditionalProperties::Schema(additional)) =
                    &schema.additional_properties
                {
                    self.visit_schema_maybe_ref(additional, visited)?;
                }
                for property in schema.properties.values() {
                    self.visit_schema_maybe_ref(property, visited)?;
                }
                for sub in schema
                    .all_of
                    .iter()
                    .chain(schema.one_of.iter())
                    .chain(schema.any_of.iter())
                {
                    self.visit_schema_maybe_ref(sub, visited)?;
                }
                if let Some(discriminator) = &schema.discriminator {
                    for reference in discriminator.mapping.values() {
                        self.visit_schema_ref_str(reference, visited)?;
                    }
                }
                Ok(())
            }
        }
    }

    fn schema_definition(
        &self,
        name: &str,
        schema: &'a MaybeRef<Schema, SchemaReference>,
    ) -> BuildResult<SchemaDefinition> {
        let mut inline = InlineSchemas::new(name);
        let schema = self.resolve_schema(schema)?;
        let mut schema =
            self.schema_definition_inner(type_name(name), schema, &mut inline, false)?;
        if self.config.open_enums.contains(name) {
            let SchemaKind::Enum {
                tag: None,
                untagged: false,
                variants,
            } = &mut schema.kind
            else {
                return Err(BuildError::InvalidInput(format!(
                    "open enum schema is not a string enum: {name}"
                )));
            };
            let unknown_name = type_name("Unknown");
            if variants.iter().any(|variant| variant.name == unknown_name) {
                return Err(BuildError::InvalidInput(format!(
                    "open enum schema already defines an `Unknown` variant: {name}"
                )));
            }
            variants.push(EnumVariant {
                name: unknown_name,
                rename: None,
                kind: EnumVariantKind::Unknown,
            });
        }
        Ok(SchemaDefinition {
            module_name: inline.module_name(),
            inline_definitions: inline.definitions,
            ..schema
        })
    }

    fn schema_definition_inner(
        &self,
        type_name: RustName,
        schema: &'a Schema,
        inline: &mut InlineSchemas,
        in_module: bool,
    ) -> BuildResult<SchemaDefinition> {
        if let Some(variants) = string_enum_variants(schema)? {
            return Ok(SchemaDefinition::new(
                type_name,
                schema,
                SchemaKind::Enum {
                    tag: None,
                    untagged: false,
                    variants,
                },
            ));
        }

        if let Some(tag) = discriminator_tag(schema) {
            let variants = self.discriminator_variants(schema, inline, in_module)?;
            return Ok(SchemaDefinition::new(
                type_name,
                schema,
                SchemaKind::Enum {
                    tag: Some(tag.to_owned()),
                    untagged: false,
                    variants,
                },
            ));
        }

        if !schema.one_of.is_empty() || !schema.any_of.is_empty() {
            if !schema.properties.is_empty() {
                return Err(BuildError::InvalidInput(format!(
                    "anyOf or oneOf schemas with sibling properties are unsupported: {type_name}"
                )));
            }
            let schemas = schema
                .one_of
                .iter()
                .chain(schema.any_of.iter())
                .collect::<Vec<_>>();
            if let Some((tag, variants)) =
                self.inferred_tagged_enum_variants(&schemas, inline, in_module)?
            {
                return Ok(SchemaDefinition::new(
                    type_name,
                    schema,
                    SchemaKind::Enum {
                        tag: Some(tag),
                        untagged: false,
                        variants,
                    },
                ));
            }
            // OpenAPI `anyOf` can legitimately match more than one variant, so a discriminator is
            // not always enough to make it equivalent to a Rust enum. Keep this fallback untagged
            // unless the variants can be proven to inherit a common discriminator.
            let variants = schemas
                .iter()
                .map(|schema| self.schema_enum_variant(schema, None))
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(SchemaDefinition::new(
                type_name,
                schema,
                SchemaKind::Enum {
                    tag: None,
                    untagged: true,
                    variants,
                },
            ));
        }

        let fields = self.collect_object_fields(schema, inline, in_module)?;
        if !fields.is_empty() {
            return Ok(SchemaDefinition::new(
                type_name,
                schema,
                SchemaKind::Struct { fields },
            ));
        }

        if let Some(map_type) = self.map_type_with_inline(schema, inline, in_module, "Value")? {
            return Ok(SchemaDefinition::new(
                type_name,
                schema,
                SchemaKind::Transparent {
                    rust_type: map_type,
                },
            ));
        }

        let rust_type = self.schema_type_inner_with_inline(
            schema,
            TypePosition::Nested,
            inline,
            in_module,
            "Item",
        )?;
        Ok(SchemaDefinition::new(
            type_name,
            schema,
            SchemaKind::Transparent { rust_type },
        ))
    }

    pub(super) fn schema_type(
        &self,
        schema: &'a MaybeRef<Schema, SchemaReference>,
        position: TypePosition,
    ) -> BuildResult<RustType> {
        let schema = match schema {
            MaybeRef::Value(schema) => schema,
            MaybeRef::Ref(reference) => {
                return self.schema_reference_type(&reference.reference, position);
            }
        };
        let mut rust_type = self.schema_type_inner(schema, position)?;
        if is_nullable(schema) {
            rust_type = RustType::Option(Box::new(rust_type));
        }
        Ok(rust_type)
    }

    fn schema_type_inner(
        &self,
        schema: &'a Schema,
        position: TypePosition,
    ) -> BuildResult<RustType> {
        if let Some(item) = transparent_all_of(schema) {
            return self.schema_type(item, position);
        }
        if has_schema_type(schema, SchemaType::Array) {
            let items = schema.items.as_deref().ok_or_else(|| {
                BuildError::InvalidInput("array schema is missing items".to_owned())
            })?;
            let item = self.schema_type(items, TypePosition::Normal)?;
            return Ok(RustType::Vec(Box::new(item)));
        }
        if let Some(map_type) = self.map_type(schema)? {
            return Ok(map_type);
        }
        if let Some(rust_type) = primitive_schema_type(schema) {
            return Ok(rust_type);
        }
        if has_schema_type(schema, SchemaType::Object) {
            return Ok(RustType::JsonValue);
        }
        Ok(RustType::Unit)
    }

    fn schema_type_with_inline(
        &self,
        schema: &'a MaybeRef<Schema, SchemaReference>,
        position: TypePosition,
        inline: &mut InlineSchemas,
        in_module: bool,
        suggested_name: &str,
    ) -> BuildResult<RustType> {
        let schema = match schema {
            MaybeRef::Value(schema) => schema,
            MaybeRef::Ref(reference) => {
                return self.schema_reference_type(&reference.reference, position);
            }
        };
        let mut rust_type = self.schema_type_inner_with_inline(
            schema,
            position,
            inline,
            in_module,
            suggested_name,
        )?;
        if is_nullable(schema) {
            rust_type = RustType::Option(Box::new(rust_type));
        }
        Ok(rust_type)
    }

    fn schema_type_inner_with_inline(
        &self,
        schema: &'a Schema,
        position: TypePosition,
        inline: &mut InlineSchemas,
        in_module: bool,
        suggested_name: &str,
    ) -> BuildResult<RustType> {
        if let Some(item) = transparent_all_of(schema) {
            return self.schema_type_with_inline(item, position, inline, in_module, suggested_name);
        }
        if has_schema_type(schema, SchemaType::Array) {
            let items = schema.items.as_deref().ok_or_else(|| {
                BuildError::InvalidInput("array schema is missing items".to_owned())
            })?;
            let item_name = if suggested_name == "Item" {
                "Item".to_owned()
            } else {
                format!("{suggested_name}Item")
            };
            let item = self.schema_type_with_inline(
                items,
                TypePosition::Normal,
                inline,
                in_module,
                &item_name,
            )?;
            return Ok(RustType::Vec(Box::new(item)));
        }
        if should_define_inline_schemas(schema) {
            return self.define_inline_schemas(schema, inline, suggested_name, in_module);
        }
        if let Some(map_type) =
            self.map_type_with_inline(schema, inline, in_module, suggested_name)?
        {
            return Ok(map_type);
        }
        if let Some(rust_type) = primitive_schema_type(schema) {
            return Ok(rust_type);
        }
        if has_schema_type(schema, SchemaType::Object) {
            return Ok(RustType::JsonValue);
        }
        Ok(RustType::Unit)
    }

    fn schema_reference_type(
        &self,
        reference: &str,
        position: TypePosition,
    ) -> BuildResult<RustType> {
        let (name, _) = self.resolve_schema_reference(reference)?;
        let rust_type = RustType::Named {
            qualifier: Vec::new(),
            name: type_name(name),
        };
        Ok(match position {
            TypePosition::Normal => rust_type,
            TypePosition::Nested => RustType::Box(Box::new(rust_type)),
        })
    }

    fn define_inline_schemas(
        &self,
        schema: &'a Schema,
        inline: &mut InlineSchemas,
        suggested_name: &str,
        in_module: bool,
    ) -> BuildResult<RustType> {
        let type_name = type_name(suggested_name);
        let definition = self.schema_definition_inner(type_name.clone(), schema, inline, true)?;
        inline.definitions.push(definition);
        if in_module {
            Ok(RustType::Named {
                qualifier: Vec::new(),
                name: type_name,
            })
        } else {
            Ok(RustType::Named {
                qualifier: vec![inline.module_name.clone()],
                name: type_name,
            })
        }
    }

    fn map_type(&self, schema: &'a Schema) -> BuildResult<Option<RustType>> {
        let Some(additional_properties) = &schema.additional_properties else {
            return Ok(None);
        };
        let value_type = match additional_properties {
            AdditionalProperties::Bool(true) => RustType::JsonValue,
            AdditionalProperties::Bool(false) => return Ok(None),
            AdditionalProperties::Schema(schema) => {
                if matches!(schema.as_ref(), MaybeRef::Value(s) if is_untyped_schema(s)) {
                    RustType::JsonValue
                } else {
                    self.schema_type(schema, TypePosition::Normal)?
                }
            }
        };
        Ok(Some(RustType::Map(Box::new(value_type))))
    }

    fn map_type_with_inline(
        &self,
        schema: &'a Schema,
        inline: &mut InlineSchemas,
        in_module: bool,
        suggested_name: &str,
    ) -> BuildResult<Option<RustType>> {
        let Some(additional_properties) = &schema.additional_properties else {
            return Ok(None);
        };
        let value_type = match additional_properties {
            AdditionalProperties::Bool(true) => RustType::JsonValue,
            AdditionalProperties::Bool(false) => return Ok(None),
            AdditionalProperties::Schema(schema) => {
                if matches!(schema.as_ref(), MaybeRef::Value(s) if is_untyped_schema(s)) {
                    RustType::JsonValue
                } else {
                    self.schema_type_with_inline(
                        schema,
                        TypePosition::Normal,
                        inline,
                        in_module,
                        &format!("{suggested_name}Value"),
                    )?
                }
            }
        };
        Ok(Some(RustType::Map(Box::new(value_type))))
    }

    fn collect_object_fields(
        &self,
        schema: &'a Schema,
        inline: &mut InlineSchemas,
        in_module: bool,
    ) -> BuildResult<Vec<SchemaField>> {
        let mut properties = BTreeMap::new();
        let mut required = BTreeSet::new();
        self.collect_object_fields_inner(schema, &mut properties, &mut required)?;
        let mut output = Vec::new();
        for (name, schema) in properties {
            let is_required = required.contains(name.as_str());
            let identifier = value_name(&name);
            let rename =
                (identifier.to_string().trim_start_matches("r#") != name).then(|| name.clone());
            let rust_type = self.schema_type_with_inline(
                schema,
                TypePosition::Nested,
                inline,
                in_module,
                &type_name(&name).to_string(),
            )?;
            let rust_type = if is_required || rust_type.is_option() {
                rust_type
            } else {
                RustType::Option(Box::new(rust_type))
            };
            output.push(SchemaField {
                name,
                identifier,
                rename,
                is_required,
                flatten: false,
                rust_type,
            });
        }
        if !output.is_empty()
            && let Some(map_type) =
                self.map_type_with_inline(schema, inline, in_module, "AdditionalProperty")?
        {
            let field_name = if output
                .iter()
                .any(|field| field.identifier.to_string() == "additional_properties")
            {
                "extra_properties"
            } else {
                "additional_properties"
            };
            output.push(SchemaField {
                name: field_name.to_owned(),
                identifier: value_name(field_name),
                rename: None,
                is_required: true,
                flatten: true,
                rust_type: map_type,
            });
        }
        Ok(output)
    }

    fn collect_object_fields_inner(
        &self,
        schema: &'a Schema,
        properties: &mut BTreeMap<String, &'a MaybeRef<Schema, SchemaReference>>,
        required: &mut BTreeSet<String>,
    ) -> BuildResult<()> {
        for item in &schema.all_of {
            let schema = self.resolve_schema(item)?;
            self.collect_object_fields_inner(schema, properties, required)?;
        }
        for value in &schema.required {
            required.insert(value.clone());
        }
        for (name, schema) in &schema.properties {
            properties.insert(name.clone(), schema);
        }
        Ok(())
    }

    fn schema_enum_variant(
        &self,
        schema: &'a MaybeRef<Schema, SchemaReference>,
        rename: Option<String>,
    ) -> BuildResult<EnumVariant> {
        let MaybeRef::Ref(reference) = schema else {
            return Err(BuildError::InvalidInput(
                "enum variant with inline schema is unsupported".to_string(),
            ));
        };
        let (name, _) = self.resolve_schema_reference(&reference.reference)?;
        let variant = type_name(name);
        let rust_type = self.schema_type(schema, TypePosition::Nested)?;
        Ok(EnumVariant {
            name: variant,
            rename,
            kind: EnumVariantKind::Tuple { rust_type },
        })
    }

    fn discriminator_variants(
        &self,
        schema: &'a Schema,
        inline: &mut InlineSchemas,
        in_module: bool,
    ) -> BuildResult<Vec<EnumVariant>> {
        let discriminator = schema.discriminator.as_ref().ok_or_else(|| {
            BuildError::InvalidInput("schema is missing discriminator".to_owned())
        })?;
        if !schema.any_of.is_empty() {
            return Err(BuildError::InvalidInput(
                "discriminator anyOf variants are unsupported".to_owned(),
            ));
        }
        let variants = if !discriminator.mapping.is_empty() {
            self.discriminator_variants_from_mapping(discriminator, None, inline, in_module)?
        } else if !schema.one_of.is_empty() {
            self.discriminator_variants_from_schemas(
                discriminator,
                &schema.one_of,
                inline,
                in_module,
            )?
        } else {
            Vec::new()
        };
        Ok(variants)
    }

    fn discriminator_variants_from_mapping(
        &self,
        discriminator: &crate::openapi::spec::Discriminator,
        references: Option<&BTreeSet<&str>>,
        inline: &mut InlineSchemas,
        in_module: bool,
    ) -> BuildResult<Vec<EnumVariant>> {
        discriminator
            .mapping
            .iter()
            .filter(|(_, reference)| {
                references.is_none_or(|references| references.contains(reference.as_str()))
            })
            .map(|(value, reference)| {
                self.discriminator_variant(
                    value.clone(),
                    reference,
                    &discriminator.property_name,
                    inline,
                    in_module,
                )
            })
            .collect()
    }

    fn discriminator_variants_from_schemas(
        &self,
        discriminator: &crate::openapi::spec::Discriminator,
        schemas: &'a [MaybeRef<Schema, SchemaReference>],
        inline: &mut InlineSchemas,
        in_module: bool,
    ) -> BuildResult<Vec<EnumVariant>> {
        schemas
            .iter()
            .map(|schema| {
                let MaybeRef::Ref(reference) = schema else {
                    return Err(BuildError::InvalidInput(
                        "discriminator variants must be schema references".to_owned(),
                    ));
                };
                let reference = &reference.reference;
                let (name, _) = self.resolve_schema_reference(reference)?;
                self.discriminator_variant(
                    name.to_owned(),
                    reference,
                    &discriminator.property_name,
                    inline,
                    in_module,
                )
            })
            .collect()
    }

    fn discriminator_variant(
        &self,
        value: String,
        reference: &str,
        tag: &str,
        inline: &mut InlineSchemas,
        in_module: bool,
    ) -> BuildResult<EnumVariant> {
        let (_, schema) = self.resolve_schema_reference(reference)?;
        let fields = self
            .collect_object_fields(schema, inline, in_module)?
            .into_iter()
            .filter(|field| field.name != tag)
            .collect::<Vec<_>>();
        let kind = if fields.is_empty() {
            EnumVariantKind::Unit
        } else {
            EnumVariantKind::Struct { fields }
        };
        Ok(EnumVariant {
            name: type_name(&value),
            rename: Some(value),
            kind,
        })
    }

    fn inferred_tagged_enum_variants(
        &self,
        schemas: &[&'a MaybeRef<Schema, SchemaReference>],
        inline: &mut InlineSchemas,
        in_module: bool,
    ) -> BuildResult<Option<(String, Vec<EnumVariant>)>> {
        if schemas.is_empty() {
            return Ok(None);
        }

        let mut inherited_discriminator = None;
        let mut references = BTreeSet::new();
        for schema in schemas {
            let MaybeRef::Ref(reference) = *schema else {
                return Ok(None);
            };
            let (_, schema) = self.resolve_schema_reference(&reference.reference)?;
            let Some((base_reference, discriminator)) = self.inherited_discriminator(schema)?
            else {
                return Ok(None);
            };
            match inherited_discriminator {
                None => inherited_discriminator = Some((base_reference, discriminator)),
                Some((existing, _)) if existing == base_reference => {}
                Some(_) => return Ok(None),
            }
            references.insert(reference.reference.as_str());
        }

        let Some((_, discriminator)) = inherited_discriminator else {
            return Ok(None);
        };
        if discriminator.mapping.is_empty() {
            return Ok(None);
        }
        let tag = discriminator.property_name.clone();
        let variants = self.discriminator_variants_from_mapping(
            discriminator,
            Some(&references),
            inline,
            in_module,
        )?;

        Ok(Some((tag, variants)))
    }

    fn inherited_discriminator(
        &self,
        schema: &'a Schema,
    ) -> BuildResult<Option<(&'a str, &'a crate::openapi::spec::Discriminator)>> {
        let mut output = None;
        for item in &schema.all_of {
            let MaybeRef::Ref(reference) = item else {
                continue;
            };
            let (_, schema) = self.resolve_schema_reference(&reference.reference)?;
            if discriminator_tag(schema).is_some() {
                if output.is_some() {
                    return Ok(None);
                }
                output = Some((reference.reference.as_str(), schema.discriminator.as_ref()));
            }
        }
        Ok(output.and_then(|(reference, discriminator)| {
            discriminator.map(|discriminator| (reference, discriminator))
        }))
    }

    pub(super) fn is_named_parameter_schema(&self, schema: &Schema) -> BuildResult<bool> {
        if string_enum_variants(schema)?.is_some() || primitive_schema_type(schema).is_some() {
            return Ok(true);
        }
        if let Some(schema) = transparent_all_of(schema) {
            return self
                .resolve_schema(schema)
                .and_then(|schema| self.is_named_parameter_schema(schema));
        }
        Ok(false)
    }
}

pub(super) fn has_schema_type(schema: &Schema, schema_type: SchemaType) -> bool {
    schema
        .r#type
        .as_ref()
        .is_some_and(|types| types.contains(&schema_type))
}

fn primitive_schema_type(schema: &Schema) -> Option<RustType> {
    if has_schema_type(schema, SchemaType::Boolean) {
        return Some(RustType::Bool);
    }
    if has_schema_type(schema, SchemaType::Integer) {
        return Some(match schema.format.as_deref() {
            Some("int64") => RustType::I64,
            _ => RustType::I32,
        });
    }
    if has_schema_type(schema, SchemaType::Number) {
        return Some(match schema.format.as_deref() {
            Some("float") => RustType::F32,
            Some("double") | None => RustType::F64,
            _ => RustType::F64,
        });
    }
    if has_schema_type(schema, SchemaType::String) {
        return Some(RustType::String);
    }
    None
}

fn is_nullable(schema: &Schema) -> bool {
    schema.nullable == Some(true) || has_schema_type(schema, SchemaType::Null)
}

fn string_enum_variants(schema: &Schema) -> BuildResult<Option<Vec<EnumVariant>>> {
    if schema.enum_values.is_empty() || !has_schema_type(schema, SchemaType::String) {
        return Ok(None);
    }
    let mut variants = Vec::new();
    for value in &schema.enum_values {
        variants.push(EnumVariant {
            name: type_name(value),
            rename: Some(value.clone()),
            kind: EnumVariantKind::Unit,
        });
    }
    Ok(Some(variants))
}

fn discriminator_tag(schema: &Schema) -> Option<&str> {
    let discriminator = schema.discriminator.as_ref()?;
    if !schema.one_of.is_empty() || !discriminator.mapping.is_empty() {
        Some(discriminator.property_name.as_str())
    } else {
        None
    }
}

fn is_untyped_schema(schema: &Schema) -> bool {
    schema.r#type.is_none()
        && schema.properties.is_empty()
        && schema.required.is_empty()
        && schema.items.is_none()
        && schema.additional_properties.is_none()
        && schema.all_of.is_empty()
        && schema.one_of.is_empty()
        && schema.any_of.is_empty()
        && schema.enum_values.is_empty()
        && schema.const_value.is_none()
        && schema.discriminator.is_none()
}

fn transparent_all_of(schema: &Schema) -> Option<&MaybeRef<Schema, SchemaReference>> {
    let [item] = schema.all_of.as_slice() else {
        return None;
    };
    (schema.r#type.is_none()
        && schema.nullable != Some(true)
        && schema.discriminator.is_none()
        && schema.properties.is_empty()
        && schema.required.is_empty()
        && schema.items.is_none()
        && schema.additional_properties.is_none()
        && schema.one_of.is_empty()
        && schema.any_of.is_empty()
        && schema.enum_values.is_empty()
        && schema.const_value.is_none())
    .then_some(item)
}

fn should_define_inline_schemas(schema: &Schema) -> bool {
    transparent_all_of(schema).is_none()
        && (!schema.enum_values.is_empty() && has_schema_type(schema, SchemaType::String)
            || discriminator_tag(schema).is_some()
            || !schema.one_of.is_empty()
            || !schema.any_of.is_empty()
            || !schema.properties.is_empty()
            || schema.all_of.iter().any(|schema| match schema {
                MaybeRef::Value(schema) => {
                    !schema.properties.is_empty() || !schema.required.is_empty()
                }
                MaybeRef::Ref(_) => false,
            }))
}

pub(super) struct SchemaDefinition {
    type_name: RustName,
    summary: Option<String>,
    description: Option<String>,
    module_name: Option<RustName>,
    inline_definitions: Vec<SchemaDefinition>,
    kind: SchemaKind,
}

enum SchemaKind {
    Enum {
        tag: Option<String>,
        untagged: bool,
        variants: Vec<EnumVariant>,
    },
    Struct {
        fields: Vec<SchemaField>,
    },
    Transparent {
        rust_type: RustType,
    },
}

struct EnumVariant {
    name: RustName,
    rename: Option<String>,
    kind: EnumVariantKind,
}

enum EnumVariantKind {
    Unit,
    Unknown,
    Tuple { rust_type: RustType },
    Struct { fields: Vec<SchemaField> },
}

struct SchemaField {
    name: String,
    identifier: RustName,
    rename: Option<String>,
    is_required: bool,
    flatten: bool,
    rust_type: RustType,
}

struct InlineSchemas {
    module_name: RustName,
    definitions: Vec<SchemaDefinition>,
}

impl InlineSchemas {
    fn new(name: &str) -> Self {
        Self {
            module_name: value_name(name),
            definitions: Vec::new(),
        }
    }

    fn module_name(&self) -> Option<RustName> {
        if self.definitions.is_empty() {
            return None;
        }
        Some(self.module_name.clone())
    }
}

impl SchemaDefinition {
    fn new(type_name: RustName, schema: &Schema, kind: SchemaKind) -> Self {
        Self {
            type_name,
            summary: schema.summary.clone(),
            description: schema.description.clone(),
            module_name: None,
            inline_definitions: Vec::new(),
            kind,
        }
    }

    pub(super) fn tokens(&self) -> BuildResult<TokenStream> {
        let module = if let Some(module_name) = &self.module_name {
            let definitions = self
                .inline_definitions
                .iter()
                .map(SchemaDefinition::non_inline_tokens)
                .collect::<BuildResult<Vec<_>>>()?;
            Some(quote! {
                pub mod #module_name {
                    use super::*;

                    #(#definitions)*
                }
            })
        } else {
            None
        };
        let schema = self.non_inline_tokens()?;
        Ok(quote! {
            #module
            #schema
        })
    }

    fn non_inline_tokens(&self) -> BuildResult<TokenStream> {
        let type_name = &self.type_name;
        let docs = doc_attrs(self.summary.as_deref(), self.description.as_deref());
        let derives = quote! { #[derive(Clone, Debug, serde::Deserialize, serde::Serialize)] };
        match &self.kind {
            SchemaKind::Enum {
                tag,
                untagged,
                variants,
            } => {
                let serde_tag = tag
                    .as_ref()
                    .map(|tag| quote! { #[serde(tag = #tag)] })
                    .or_else(|| untagged.then(|| quote! { #[serde(untagged)] }));
                let display = (tag.is_none()
                    && !*untagged
                    && variants.iter().all(|x| {
                        matches!(x.kind, EnumVariantKind::Unit | EnumVariantKind::Unknown)
                    }))
                .then(|| generate_enum_display_impl(type_name, variants));
                let variants = variants.iter().map(generate_enum_variant);
                Ok(quote! {
                    #(#docs)*
                    #derives
                    #serde_tag
                    pub enum #type_name {
                        #(#variants)*
                    }

                    #display
                })
            }
            SchemaKind::Struct { fields } => {
                let fields = fields.iter().map(generate_schema_field);
                Ok(quote! {
                    #(#docs)*
                    #derives
                    pub struct #type_name {
                        #(#fields)*
                    }
                })
            }
            SchemaKind::Transparent { rust_type } => {
                let display = generate_transparent_display_impl(type_name, rust_type);
                Ok(quote! {
                    #(#docs)*
                    #derives
                    #[serde(transparent)]
                    pub struct #type_name(pub #rust_type);

                    #display
                })
            }
        }
    }
}

fn generate_enum_display_impl(type_name: &RustName, variants: &[EnumVariant]) -> TokenStream {
    let arms = variants.iter().map(|variant| {
        let name = &variant.name;
        if matches!(variant.kind, EnumVariantKind::Unknown) {
            return quote! {
                Self::#name(value) => f.write_str(value),
            };
        }
        let value = variant
            .rename
            .clone()
            .unwrap_or_else(|| variant.name.to_string());
        quote! {
            Self::#name => f.write_str(#value),
        }
    });
    quote! {
        impl ::std::fmt::Display for #type_name {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                match self {
                    #(#arms)*
                }
            }
        }
    }
}

fn generate_transparent_display_impl(
    type_name: &RustName,
    rust_type: &RustType,
) -> Option<TokenStream> {
    rust_type_is_displayable(rust_type).then(|| {
        quote! {
            impl ::std::fmt::Display for #type_name {
                fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                    self.0.fmt(f)
                }
            }
        }
    })
}

fn rust_type_is_displayable(rust_type: &RustType) -> bool {
    match rust_type {
        RustType::Bool
        | RustType::I32
        | RustType::I64
        | RustType::F32
        | RustType::F64
        | RustType::String => true,
        RustType::Unit
        | RustType::JsonValue
        | RustType::Named { .. }
        | RustType::Box(_)
        | RustType::Option(_)
        | RustType::Vec(_)
        | RustType::Map(_) => false,
    }
}

fn generate_enum_variant(variant: &EnumVariant) -> TokenStream {
    let name = &variant.name;
    let rename = variant
        .rename
        .as_ref()
        .map(|value| quote! { #[serde(rename = #value)] });
    match &variant.kind {
        EnumVariantKind::Unit => {
            quote! {
                #rename
                #name,
            }
        }
        EnumVariantKind::Unknown => {
            quote! {
                #[serde(untagged)]
                #name(String),
            }
        }
        EnumVariantKind::Tuple { rust_type } => {
            quote! {
                #rename
                #name(#rust_type),
            }
        }
        EnumVariantKind::Struct { fields } => {
            let fields = fields.iter().map(generate_enum_variant_field);
            quote! {
                #rename
                #name {
                    #(#fields)*
                },
            }
        }
    }
}

fn generate_enum_variant_field(field: &SchemaField) -> TokenStream {
    generate_field(field, quote! {})
}

fn generate_schema_field(field: &SchemaField) -> TokenStream {
    generate_field(field, quote! { pub })
}

fn generate_field(field: &SchemaField, visibility: TokenStream) -> TokenStream {
    let name = &field.identifier;
    let rust_type = &field.rust_type;
    if field.flatten {
        return quote! {
            #[serde(default, flatten)]
            #visibility #name: #rust_type,
        };
    }
    let rename = field
        .rename
        .as_ref()
        .map(|value| quote! { #[serde(rename = #value)] });
    let optional = (!field.is_required && field.rust_type.is_option())
        .then(|| quote! { #[serde(default, skip_serializing_if = "Option::is_none")] });
    quote! {
        #rename
        #optional
        #visibility #name: #rust_type,
    }
}
