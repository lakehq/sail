// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use datafusion_common::{DataFusionError, Result, not_impl_err, plan_datafusion_err, plan_err};
use sail_common::spec::{Expr, Literal, NullOrdering, SortDirection as SqlDirection};
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use sail_sql_analyzer::parser::parse_sort_order;
use serde::{Deserialize, Serialize};

use super::arguments::optional_string;
use crate::spec::{
    NullOrder, PrimitiveType, Schema, SortDirection, SortField, TableMetadata, Transform, Type,
};

/// A rewrite may use an order that is not registered in the table metadata.
#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub(crate) enum RewriteSort {
    Ordered {
        fields: Vec<SortField>,
        order_id: i32,
    },
    ZOrder {
        source_ids: Vec<i32>,
        var_length: u32,
        max_output_size: u32,
    },
}

impl RewriteSort {
    pub(crate) fn order_id(&self) -> i32 {
        match self {
            Self::Ordered { order_id, .. } => *order_id,
            Self::ZOrder { .. } => 0,
        }
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/procedures/RewriteDataFilesProcedure.java#L159-L247
pub(super) fn rewrite_sort(
    invocation: &LakeProcedureInvocation,
    metadata: &TableMetadata,
    case_sensitive: bool,
    options: &mut BTreeMap<String, String>,
) -> Result<Option<RewriteSort>> {
    let strategy = optional_string(invocation, "strategy")?;
    let order = optional_string(invocation, "sort_order")?;
    if let Some(strategy) = strategy {
        if strategy.eq_ignore_ascii_case("binpack") {
            if order.is_some() {
                return plan_err!("Cannot set rewrite mode, it has already been set to binpack");
            }
            return Ok(None);
        }
        if !strategy.eq_ignore_ascii_case("sort") {
            return plan_err!(
                "unsupported strategy: {strategy}. Only binpack or sort is supported"
            );
        }
    } else if order.is_none() {
        return Ok(None);
    }

    let Some(order) = order else {
        // The ordinary writer already enforces the table's current sort order.
        if !metadata.sort_orders.iter().any(|order| {
            !order.is_unsorted()
                && Some(order.order_id) == metadata.default_sort_order_id.map(i64::from)
        }) {
            return plan_err!("Cannot sort data without a valid sort order");
        }
        return Ok(None);
    };
    let schema = metadata
        .current_schema()
        .ok_or_else(|| plan_datafusion_err!("Missing Iceberg schema"))?;
    let terms = parse_sort_order(&order)
        .map_err(|_| plan_datafusion_err!("Unable to parse sortOrder: {order}"))?;
    let mut fields = Vec::new();
    let mut z_columns = Vec::new();
    let mut has_hilbert = false;
    for term in terms {
        let (column, transform) = match *term.child {
            Expr::UnresolvedFunction(f) => {
                let [name] = f.function_name.parts() else {
                    return plan_err!("Unable to parse sortOrder: {order}");
                };
                if !f.named_arguments.is_empty()
                    || f.is_distinct
                    || f.filter.is_some()
                    || f.order_by.is_some()
                    || f.ignore_nulls.is_some()
                {
                    return plan_err!("Unable to parse sortOrder: {order}");
                }
                if name.as_ref().eq_ignore_ascii_case("zorder") {
                    if f.arguments.is_empty() {
                        return plan_err!("Cannot ZOrder when no columns are specified");
                    }
                    for arg in &f.arguments {
                        z_columns.push(column_name(arg)?);
                    }
                    continue;
                }
                if name.as_ref().eq_ignore_ascii_case("hilbert") {
                    if f.arguments.is_empty() {
                        return plan_err!("Cannot Hilbert sort when no columns are specified");
                    }
                    for arg in &f.arguments {
                        column_name(arg)?;
                    }
                    has_hilbert = true;
                    continue;
                }
                sort_transform(name.as_ref(), &f.arguments)?
            }
            expr => (column_name(&expr)?, Transform::Identity),
        };
        // Iceberg's SortOrder builder always binds ordinary sort terms case-sensitively.
        let source = schema
            .field_by_name(&column)
            .ok_or_else(|| plan_datafusion_err!("Cannot find field '{column}' in struct"))?;
        if schema.field_path_by_id(source.id).is_none() {
            return plan_err!("Cannot sort by field '{column}' nested inside a list or map");
        }
        transform
            .result_type(&source.field_type)
            .map_err(DataFusionError::Plan)?;
        let descending = term.direction == SqlDirection::Descending;
        let null_order = match term.null_ordering {
            NullOrdering::NullsFirst => NullOrder::First,
            NullOrdering::NullsLast => NullOrder::Last,
            NullOrdering::Unspecified if descending => NullOrder::Last,
            NullOrdering::Unspecified => NullOrder::First,
        };
        fields.push(SortField {
            source_id: source.id,
            source_ids: vec![],
            transform,
            direction: if descending {
                SortDirection::Descending
            } else {
                SortDirection::Ascending
            },
            null_order,
        });
    }
    if has_hilbert {
        if !z_columns.is_empty() {
            return plan_err!("Cannot mix Zorder and Hilbert sort expressions: {order}");
        }
        if !fields.is_empty() {
            return plan_err!(
                "Cannot mix identity sort columns and a Zorder or Hilbert sort expression: {order}"
            );
        }
        return not_impl_err!("Iceberg Hilbert sort order is not implemented yet");
    }
    if z_columns.is_empty() {
        let order_id = metadata
            .sort_orders
            .iter()
            .find(|order| order.fields == fields)
            .map_or(0, |order| order.order_id);
        return Ok(Some(RewriteSort::Ordered {
            fields,
            order_id: i32::try_from(order_id)
                .map_err(|_| plan_datafusion_err!("Iceberg sort order ID overflow"))?,
        }));
    }
    if !fields.is_empty() {
        return plan_err!("Cannot mix identity sort columns and a Zorder expression: {order}");
    }
    let source_ids = zorder_columns(metadata, schema, case_sensitive, z_columns)?;
    let mut size = |key: &str, default| -> Result<u32> {
        let Some(value) = options.remove(key) else {
            return Ok(default);
        };
        value
            .parse::<i32>()
            .ok()
            .filter(|n| *n > 0)
            .map(|n| n as u32)
            .ok_or_else(|| plan_datafusion_err!("ZOrder option '{key}' must be positive"))
    };
    Ok(Some(RewriteSort::ZOrder {
        source_ids,
        var_length: size("var-length-contribution", 8)?,
        max_output_size: size("max-output-size", i32::MAX as u32)?,
    }))
}
// SPDX-SnippetEnd

fn column_name(expr: &Expr) -> Result<String> {
    let Expr::UnresolvedAttribute { name, .. } = expr else {
        return plan_err!("Iceberg sort order requires a column reference");
    };
    Ok(Vec::<String>::from(name.clone()).join("."))
}

fn sort_transform(name: &str, args: &[Expr]) -> Result<(String, Transform)> {
    let (column, transform) = match (name.to_ascii_lowercase().as_str(), args) {
        ("identity", [column]) => (column, Transform::Identity),
        ("years" | "year", [column]) => (column, Transform::Year),
        ("months" | "month", [column]) => (column, Transform::Month),
        ("days" | "day" | "date", [column]) => (column, Transform::Day),
        ("hours" | "hour" | "date_hour", [column]) => (column, Transform::Hour),
        (
            function @ ("bucket" | "truncate"),
            [Expr::Literal(width), column] | [column, Expr::Literal(width)],
        ) => {
            let width = match width {
                Literal::Int32 { value: Some(n) } if *n > 0 => *n as u32,
                Literal::Int64 { value: Some(n) } if *n > 0 && *n < i64::from(i32::MAX) => {
                    *n as u32
                }
                _ => return plan_err!("Unsupported width for transform: {name}"),
            };
            (
                column,
                if function == "bucket" {
                    Transform::Bucket(width)
                } else {
                    Transform::Truncate(width)
                },
            )
        }
        _ => return plan_err!("Invalid Iceberg sort transform '{name}' or arguments"),
    };
    Ok((column_name(column)?, transform))
}

fn zorder_columns(
    metadata: &TableMetadata,
    schema: &Schema,
    case_sensitive: bool,
    columns: Vec<String>,
) -> Result<Vec<i32>> {
    let lookup = |name: &str| {
        if case_sensitive {
            Ok(schema.field_by_name(name))
        } else {
            schema
                .field_by_name_case_insensitive(name)
                .map_err(DataFusionError::Plan)
        }
    };
    if lookup("ICEZVALUE")?.is_some() {
        return plan_err!("Cannot zorder because the table has a column named 'ICEZVALUE'");
    }
    let mut ids = Vec::new();
    for column in columns {
        let source = lookup(&column)?
            .ok_or_else(|| plan_datafusion_err!("Cannot find column '{column}' in table schema"))?;
        if schema.field_path_by_id(source.id).is_none() {
            return plan_err!("Cannot ZOrder by field '{column}' nested inside a list or map");
        }
        if metadata.default_partition_spec().is_some_and(|spec| {
            spec.fields()
                .iter()
                .any(|field| field.source_id == source.id && field.transform == Transform::Identity)
        }) {
            continue;
        }
        if !supports_zorder(source.field_type.as_ref()) {
            return plan_err!("Unsupported Iceberg ZOrder type: {}", source.field_type);
        }
        ids.push(source.id);
    }
    if ids.is_empty() {
        return plan_err!(
            "Cannot ZOrder, all columns provided were identity partition columns and cannot be used"
        );
    }
    Ok(ids)
}

fn supports_zorder(field_type: &Type) -> bool {
    matches!(
        field_type,
        Type::Primitive(
            PrimitiveType::Boolean
                | PrimitiveType::Int
                | PrimitiveType::Long
                | PrimitiveType::Float
                | PrimitiveType::Double
                | PrimitiveType::Date
                | PrimitiveType::Timestamp
                | PrimitiveType::Timestamptz
                | PrimitiveType::TimestampNs
                | PrimitiveType::TimestamptzNs
                | PrimitiveType::String
                | PrimitiveType::Uuid
                | PrimitiveType::Fixed(_)
                | PrimitiveType::Binary
        )
    )
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};

    use super::*;
    use crate::procedure::IcebergProcedureType;
    use crate::spec::{FormatVersion, ListType, MapType, NestedField, PartitionSpec};

    fn test_metadata() -> Result<TableMetadata> {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "v",
                    Type::Primitive(PrimitiveType::Variant),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "geom",
                    Type::Primitive(PrimitiveType::Geometry { crs: None }),
                )),
                Arc::new(NestedField::optional(
                    4,
                    "geog",
                    Type::Primitive(PrimitiveType::Geography {
                        crs: None,
                        algorithm: None,
                    }),
                )),
                Arc::new(NestedField::optional(
                    5,
                    "unk",
                    Type::Primitive(PrimitiveType::Unknown),
                )),
                Arc::new(NestedField::optional(
                    6,
                    "arr",
                    Type::List(ListType::new(Arc::new(NestedField::optional(
                        7,
                        "element",
                        Type::Primitive(PrimitiveType::Int),
                    )))),
                )),
                Arc::new(NestedField::optional(
                    8,
                    "mp",
                    Type::Map(MapType::new(
                        Arc::new(NestedField::required(
                            9,
                            "key",
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            10,
                            "value",
                            Type::Primitive(PrimitiveType::Int),
                        )),
                    )),
                )),
            ])
            .build()
            .map_err(DataFusionError::Plan)?;
        Ok(TableMetadata {
            format_version: FormatVersion::V3,
            table_uuid: None,
            location: "memory://bucket/t".to_string(),
            last_sequence_number: 0,
            last_updated_ms: 0,
            last_column_id: 10,
            schemas: vec![schema],
            current_schema_id: 0,
            partition_specs: vec![PartitionSpec::unpartitioned_spec()],
            default_spec_id: 0,
            last_partition_id: 999,
            properties: HashMap::new(),
            current_snapshot_id: None,
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: None,
        })
    }

    fn call_with_sort_order(order: &str) -> Result<LakeProcedureInvocation> {
        let procedure = IcebergProcedureType::RewriteDataFiles
            .descriptor()
            .ok_or_else(|| plan_datafusion_err!("missing rewrite_data_files descriptor"))?;
        Ok(LakeProcedureInvocation {
            procedure,
            arguments: vec![
                LakeProcedureValue::Utf8("t".to_string()),
                LakeProcedureValue::Null,
                LakeProcedureValue::Utf8(order.to_string()),
                LakeProcedureValue::Null,
                LakeProcedureValue::Null,
                LakeProcedureValue::Null,
            ],
        })
    }

    #[test]
    fn rewrite_sort_rejects_v3_unsortable_and_collection_nested_fields() -> Result<()> {
        let metadata = test_metadata()?;
        for (order, expected) in [
            ("v ASC", "not a valid input type of identity transform"),
            (
                "identity(v)",
                "not a valid input type of identity transform",
            ),
            ("geom ASC", "not a valid input type of identity transform"),
            ("geog ASC", "not a valid input type of identity transform"),
            ("zorder(v, id)", "Unsupported Iceberg ZOrder type: variant"),
            (
                "zorder(geom, id)",
                "Unsupported Iceberg ZOrder type: geometry",
            ),
            (
                "zorder(geog, id)",
                "Unsupported Iceberg ZOrder type: geography",
            ),
            (
                "zorder(unk, id)",
                "Unsupported Iceberg ZOrder type: unknown",
            ),
            ("arr.element ASC", "nested inside a list or map"),
            ("mp.key ASC", "nested inside a list or map"),
            ("mp.value ASC", "nested inside a list or map"),
            ("zorder(arr.element, id)", "nested inside a list or map"),
            ("zorder(mp.key, id)", "nested inside a list or map"),
        ] {
            let mut options = BTreeMap::new();
            match rewrite_sort(
                &call_with_sort_order(order)?,
                &metadata,
                false,
                &mut options,
            ) {
                Err(err) => {
                    assert!(
                        err.to_string().contains(expected),
                        "order `{order}` produced unexpected error: {err}"
                    );
                }
                Ok(sort) => return plan_err!("order `{order}` unexpectedly succeeded: {sort:?}"),
            }
        }
        let mut options = BTreeMap::new();
        assert!(
            rewrite_sort(
                &call_with_sort_order("unk ASC")?,
                &metadata,
                false,
                &mut options
            )
            .is_ok()
        );
        Ok(())
    }

    #[test]
    fn zorder_skips_non_zorderable_identity_partition_column() -> Result<()> {
        let mut metadata = test_metadata()?;
        metadata.schemas[0] = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "p",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 9,
                        scale: 2,
                    }),
                )),
            ])
            .build()
            .map_err(DataFusionError::Plan)?;
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "p", Transform::Identity)
            .build();
        metadata.partition_specs = vec![spec];
        let mut options = BTreeMap::new();
        assert_eq!(
            rewrite_sort(
                &call_with_sort_order("zorder(p, id)")?,
                &metadata,
                false,
                &mut options
            )?,
            Some(RewriteSort::ZOrder {
                source_ids: vec![1],
                var_length: 8,
                max_output_size: i32::MAX as u32,
            })
        );
        Ok(())
    }
}
