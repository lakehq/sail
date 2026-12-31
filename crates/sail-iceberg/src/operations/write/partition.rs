// SPDX-License-Identifier: Apache-2.0

use std::hash::{Hash, Hasher};

use datafusion::arrow::array::{Array, ArrayRef, StructArray, UInt32Array, make_array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute;
use datafusion::arrow::record_batch::RecordBatch;

use crate::spec::partition::UnboundPartitionSpec;
use crate::spec::schema::Schema as IcebergSchema;
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::utils::conversions::array_value_to_literal;
use crate::utils::transform::apply_transform;

/// Iceberg partition equality distinguishes signed zeros but treats all NaNs as equal.
/// Keep the original literals for manifest output and add the zero sign only for lookups.
#[derive(Clone, Debug, Default, Eq)]
pub(super) struct PartitionValues(pub(super) Vec<Option<Literal>>);

impl PartitionValues {
    fn fields(&self) -> impl Iterator<Item = (&Option<Literal>, bool)> {
        self.0.iter().map(|value| {
            let negative_zero = match value {
                Some(Literal::Primitive(PrimitiveLiteral::Float(v))) => {
                    v.to_bits() == (-0.0_f32).to_bits()
                }
                Some(Literal::Primitive(PrimitiveLiteral::Double(v))) => {
                    v.to_bits() == (-0.0_f64).to_bits()
                }
                _ => false,
            };
            (value, negative_zero)
        })
    }
}

impl PartialEq for PartitionValues {
    fn eq(&self, other: &Self) -> bool {
        self.fields().eq(other.fields())
    }
}

impl Hash for PartitionValues {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for field in self.fields() {
            field.hash(state);
        }
    }
}

pub(super) struct PartitionBatchResult {
    pub(super) record_batch: RecordBatch,
    pub(super) partition_values: PartitionValues,
    pub(super) partition_dir: String,
}

fn encode_partition_path_component(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

pub(crate) fn build_partition_dir(
    spec: &UnboundPartitionSpec,
    iceberg_schema: &IcebergSchema,
    values: &[Option<Literal>],
) -> Result<String, String> {
    if spec.fields.is_empty() {
        return Ok(String::new());
    }
    let mut segs = Vec::new();
    for (i, field) in spec.fields.iter().enumerate() {
        if field.transform == crate::spec::Transform::Void {
            segs.push(format!(
                "{}=null",
                encode_partition_path_component(&field.name)
            ));
            continue;
        }
        let source_field = iceberg_schema
            .field_by_id(field.source_id)
            .ok_or_else(|| format!("Unknown partition source field id {}", field.source_id))?;
        let result_type = field.transform.result_type(&source_field.field_type)?;
        let val = values
            .get(i)
            .ok_or_else(|| format!("Missing value for partition field '{}'", field.name))?
            .as_ref();
        let human = field.transform.to_human_string(&result_type, val);

        segs.push(format!(
            "{}={}",
            encode_partition_path_component(&field.name),
            encode_partition_path_component(&human)
        ));
    }
    Ok(segs.join("/"))
}

pub(super) fn split_record_batch_by_partition(
    batch: &RecordBatch,
    spec: &UnboundPartitionSpec,
    iceberg_schema: &IcebergSchema,
) -> Result<Vec<PartitionBatchResult>, String> {
    if batch.num_rows() == 0 {
        return Ok(vec![]);
    }
    if spec.fields.is_empty() {
        return Ok(vec![PartitionBatchResult {
            record_batch: batch.clone(),
            partition_values: PartitionValues::default(),
            partition_dir: String::new(),
        }]);
    }

    use std::collections::HashMap;
    // Preserve first-seen partition encounter order so clustered/sorted boundary batches
    // never reorder partitions and trigger spurious extra file flushes.
    let mut group_slots: HashMap<PartitionValues, usize> = HashMap::new();
    let mut groups: Vec<(PartitionValues, Vec<u32>)> = Vec::new();
    let partition_inputs = spec
        .fields
        .iter()
        .map(|field| {
            if field.transform == crate::spec::Transform::Void {
                return Ok(None);
            }
            let source_field = iceberg_schema
                .field_by_id(field.source_id)
                .ok_or_else(|| format!("Unknown partition source field id {}", field.source_id))?;
            let path = iceberg_schema
                .field_path_by_id(field.source_id)
                .ok_or_else(|| {
                    format!(
                        "Partition source {} is nested inside a collection",
                        field.source_id
                    )
                })?;
            let column = partition_source_column(batch, &path)?;
            Ok(Some((field, source_field.field_type.as_ref(), column)))
        })
        .collect::<Result<Vec<_>, String>>()?;

    let num_rows = batch.num_rows();
    for row in 0..num_rows {
        let mut vals: Vec<Option<Literal>> = Vec::with_capacity(spec.fields.len());
        for input in &partition_inputs {
            let Some((field, source_type, column)) = input else {
                vals.push(None);
                continue;
            };
            let literal = array_value_to_literal(column, row, source_type).map_err(|error| {
                format!(
                    "Failed to extract partition field '{}' at row {row}: {error}",
                    field.name
                )
            })?;
            vals.push(apply_transform(field.transform, source_type, literal));
        }
        let vals = PartitionValues(vals);
        if let Some(&slot) = group_slots.get(&vals) {
            groups[slot].1.push(row as u32);
        } else {
            let slot = groups.len();
            group_slots.insert(vals.clone(), slot);
            groups.push((vals, vec![row as u32]));
        }
    }

    let single_partition = groups.len() == 1;
    let mut out: Vec<PartitionBatchResult> = Vec::with_capacity(groups.len());
    for (partition_values, group_indices) in groups {
        let partition_dir = build_partition_dir(spec, iceberg_schema, &partition_values.0)?;
        let rb = if single_partition {
            batch.clone()
        } else if let (Some(&first), Some(&last)) = (group_indices.first(), group_indices.last())
            && (last - first) as usize + 1 == group_indices.len()
        {
            // Zero-copy slice when all rows for a partition form a contiguous run (common in
            // clustered/sorted batches).
            batch.slice(first as usize, group_indices.len())
        } else {
            let indices = UInt32Array::from(group_indices);
            compute::take_record_batch(batch, &indices).map_err(|e| e.to_string())?
        };
        out.push(PartitionBatchResult {
            record_batch: rb,
            partition_values,
            partition_dir,
        });
    }

    Ok(out)
}

fn partition_source_column(
    batch: &RecordBatch,
    path: &[crate::spec::NestedFieldRef],
) -> Result<ArrayRef, String> {
    let (root, children) = path.split_first().ok_or("Empty partition source path")?;
    let mut column = batch
        .column_by_name(&root.name)
        .cloned()
        .ok_or_else(|| format!("Missing partition source column '{}'", root.name))?;
    for field in children {
        let parent = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                format!(
                    "Partition source parent of '{}' is not a struct",
                    field.name
                )
            })?;
        let child = parent
            .column_by_name(&field.name)
            .ok_or_else(|| format!("Missing partition source field '{}'", field.name))?;
        column = make_array(
            child
                .to_data()
                .into_builder()
                .nulls(NullBuffer::union(parent.nulls(), child.nulls()))
                .build()
                .map_err(|error| error.to_string())?,
        );
    }
    Ok(column)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{PartitionValues, build_partition_dir};
    use crate::spec::partition::{UnboundPartitionField, UnboundPartitionSpec};
    use crate::spec::{
        Literal, NestedField, PrimitiveLiteral, PrimitiveType, Schema, Transform, Type,
    };

    #[test]
    fn partition_keys_group_nan_payloads_but_distinguish_signed_zeros() {
        use std::collections::HashSet;

        let key = |f: f32, d: f64| {
            PartitionValues(vec![
                Some(Literal::Primitive(PrimitiveLiteral::Float(f.into()))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(d.into()))),
            ])
        };
        let mut keys = HashSet::new();
        assert!(keys.insert(key(-0.0, 0.0)));
        assert!(keys.insert(key(0.0, -0.0)));
        assert!(keys.insert(key(0.0, 0.0)));
        assert!(keys.insert(key(f32::NAN, f64::NAN)));
        assert!(!keys.insert(key(
            f32::from_bits(0xffc0_0001),
            f64::from_bits(0x7ff8_0000_0000_0001)
        )));
    }

    #[test]
    fn partition_directory_uses_iceberg_human_strings() -> Result<(), String> {
        let schema = Schema::builder()
            .with_fields([
                Arc::new(NestedField::new(
                    1,
                    "time_value",
                    Type::Primitive(PrimitiveType::Time),
                    false,
                )),
                Arc::new(NestedField::new(
                    2,
                    "decimal_value",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 9,
                        scale: 2,
                    }),
                    false,
                )),
                Arc::new(NestedField::new(
                    3,
                    "uuid_value",
                    Type::Primitive(PrimitiveType::Uuid),
                    false,
                )),
                Arc::new(NestedField::new(
                    4,
                    "fixed_value",
                    Type::Primitive(PrimitiveType::Fixed(3)),
                    false,
                )),
                Arc::new(NestedField::new(
                    5,
                    "binary_value",
                    Type::Primitive(PrimitiveType::Binary),
                    false,
                )),
            ])
            .build()?;
        let spec = UnboundPartitionSpec {
            spec_id: None,
            fields: vec![
                UnboundPartitionField {
                    field_id: None,
                    source_id: 1,
                    name: "time_part".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    field_id: None,
                    source_id: 2,
                    name: "decimal_part".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    field_id: None,
                    source_id: 3,
                    name: "uuid_part".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    field_id: None,
                    source_id: 4,
                    name: "fixed_part".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    field_id: None,
                    source_id: 5,
                    name: "binary_part".to_string(),
                    transform: Transform::Identity,
                },
            ],
        };
        let values = vec![
            Some(Literal::Primitive(PrimitiveLiteral::Long(36_775_038_194))),
            Some(Literal::Primitive(PrimitiveLiteral::Int128(1_234))),
            Some(Literal::Primitive(PrimitiveLiteral::UInt128(
                0x00112233_4455_6677_8899_aabbccddeeff,
            ))),
            Some(Literal::Primitive(PrimitiveLiteral::Binary(vec![1, 2, 3]))),
            Some(Literal::Primitive(PrimitiveLiteral::Binary(vec![
                0xfb, 0xff,
            ]))),
        ];

        assert_eq!(
            build_partition_dir(&spec, &schema, &values)?,
            "time_part=10%3A12%3A55.038194/decimal_part=12.34/uuid_part=00112233-4455-6677-8899-aabbccddeeff/fixed_part=AQID/binary_part=%2B%2F8%3D"
        );
        Ok(())
    }

    #[test]
    fn split_record_batch_preserves_encounter_order_for_boundary_batches() -> Result<(), String> {
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::arrow::record_batch::RecordBatch;

        use super::split_record_batch_by_partition;

        let iceberg_schema = Schema::builder()
            .with_fields([Arc::new(NestedField::new(
                1,
                "part",
                Type::Primitive(PrimitiveType::Int),
                false,
            ))])
            .build()?;
        let spec = UnboundPartitionSpec {
            spec_id: None,
            fields: vec![UnboundPartitionField {
                field_id: None,
                source_id: 1,
                name: "part".to_string(),
                transform: Transform::Identity,
            }],
        };
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "part",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(Int32Array::from(vec![3, 3, 7, 7, 7, 1]))],
        )
        .map_err(|e| e.to_string())?;

        let parts = split_record_batch_by_partition(&batch, &spec, &iceberg_schema)?;
        let dirs: Vec<&str> = parts.iter().map(|p| p.partition_dir.as_str()).collect();
        let rows: Vec<usize> = parts.iter().map(|p| p.record_batch.num_rows()).collect();
        assert_eq!(dirs, vec!["part=3", "part=7", "part=1"]);
        assert_eq!(rows, vec![2, 3, 1]);
        Ok(())
    }
}
