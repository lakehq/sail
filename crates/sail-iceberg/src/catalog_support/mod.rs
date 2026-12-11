// SPDX-License-Identifier: Apache-2.0

pub(crate) mod commit;

use std::collections::HashSet;

use datafusion_common::{Result, plan_datafusion_err};
use sail_common_datafusion::catalog::iceberg::{
    IcebergDisplayColumn, IcebergTableDisplay, WRITE_LOCATION_PROPERTIES,
};

use crate::spec::{PrimitiveType, TableMetadata, Type};

/// [IcebergToGlueConverter](https://github.com/apache/iceberg/blob/8224af8c6628099564f01240072cf823d5f4a9b5/aws/src/main/java/org/apache/iceberg/aws/glue/IcebergToGlueConverter.java) builds a best-effort display. Current names win, followed by the first schema
/// in metadata order in which each remaining name appears.
pub(crate) fn table_display(metadata: &TableMetadata) -> Result<IcebergTableDisplay> {
    let current = metadata
        .current_schema()
        .ok_or_else(|| plan_datafusion_err!("Missing Iceberg schema"))?;
    let mut names = HashSet::new();
    let mut columns = Vec::new();
    for schema in std::iter::once(current).chain(
        metadata
            .schemas
            .iter()
            .filter(|s| s.schema_id() != current.schema_id()),
    ) {
        for field in schema.fields() {
            if names.insert(field.name.as_str()) {
                columns.push(IcebergDisplayColumn {
                    name: field.name.clone(),
                    type_name: glue_type_name(&field.field_type),
                    field_id: field.id,
                    optional: !field.required,
                    current: schema.schema_id() == current.schema_id(),
                    doc: field.doc.clone().filter(|doc| !doc.is_empty()),
                });
            }
        }
    }
    let mut seen_locations = HashSet::new();
    let mut additional_locations = Vec::new();
    for key in WRITE_LOCATION_PROPERTIES {
        if let Some(value) = metadata.properties.get(*key)
            && seen_locations.insert(value.as_str())
        {
            additional_locations.push(value.clone());
        }
    }
    Ok(IcebergTableDisplay {
        location: metadata.location.clone(),
        description: metadata.properties.get("comment").cloned(),
        additional_locations,
        columns,
    })
}

fn glue_type_name(ty: &Type) -> String {
    match ty {
        Type::Primitive(ty) => match ty {
            PrimitiveType::Time | PrimitiveType::Uuid | PrimitiveType::String => "string".into(),
            PrimitiveType::Long => "bigint".into(),
            PrimitiveType::Timestamptz => "timestamp".into(),
            PrimitiveType::TimestamptzNs | PrimitiveType::TimestampNs => "timestamp_nano".into(),
            PrimitiveType::Fixed(_) => "binary".into(),
            PrimitiveType::Geometry { .. } => "geometry".into(),
            PrimitiveType::Geography { .. } => "geography".into(),
            PrimitiveType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
            other => other.to_string(),
        },
        Type::Struct(ty) => {
            let fields = ty
                .fields()
                .iter()
                .map(|f| format!("{}:{}", f.name, glue_type_name(&f.field_type)))
                .collect::<Vec<_>>();
            format!("struct<{}>", fields.join(","))
        }
        Type::List(ty) => format!("array<{}>", glue_type_name(&ty.element_field.field_type)),
        Type::Map(ty) => format!(
            "map<{},{}>",
            glue_type_name(&ty.key_field.field_type),
            glue_type_name(&ty.value_field.field_type)
        ),
    }
}
