// SPDX-License-Identifier: Apache-2.0

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::fmt::{Display, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, BinaryBuilder, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Int32Type, Schema};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err, plan_err};

use crate::metadata_relation::files::unified_partition_type_from_parts;
use crate::physical_plan::IcebergWriteContext;
use crate::row_level_metadata::RowLevelFileMetadata;
use crate::spec::{Literal, PrimitiveType, Type};
use crate::utils::conversions::to_scalar;

/// Source tuple positions and types, in partition field ID order, by spec ID.
type PartitionFields = BTreeMap<i32, Vec<(usize, PrimitiveType)>>;

/// The source spec ID precedes this key in the exchange. Fields missing from
/// that spec would be constant nulls, so only encode fields present in it.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct IcebergSourcePartitionExpr {
    inputs: [Arc<dyn PhysicalExpr>; 2],
    fields: PartitionFields,
}

impl IcebergSourcePartitionExpr {
    pub(crate) fn try_new(
        spec_id: Arc<dyn PhysicalExpr>,
        metadata: Arc<dyn PhysicalExpr>,
        context: &IcebergWriteContext,
    ) -> Result<Self> {
        let Some(base) = &context.base_table else {
            return plan_err!("Iceberg source partition requires a base table");
        };
        let partition = unified_partition_type_from_parts(
            &context.writer_schema,
            &[],
            &base.partition_specs,
            false,
        )?;
        let mut fields = BTreeMap::new();
        for spec in &base.partition_specs {
            let mut positions = Vec::new();
            for field in partition.fields() {
                if let Some(index) = spec.fields().iter().position(|f| f.field_id == field.id) {
                    let Some(ty) = field.field_type.as_primitive_type() else {
                        return plan_err!("Iceberg partition field {} must be primitive", field.id);
                    };
                    positions.push((index, ty.clone()));
                }
            }
            fields.insert(spec.spec_id(), positions);
        }
        Ok(Self {
            inputs: [spec_id, metadata],
            fields,
        })
    }

    pub fn from_parts(inputs: &[Arc<dyn PhysicalExpr>], fields: PartitionFields) -> Result<Self> {
        let [spec_id, metadata] = inputs else {
            return plan_err!("Iceberg source partition requires spec ID and file metadata");
        };
        Ok(Self {
            inputs: [spec_id.clone(), metadata.clone()],
            fields,
        })
    }

    pub fn fields(&self) -> &PartitionFields {
        &self.fields
    }

    fn key(&self, spec_id: i32, json: &str) -> Result<Vec<u8>> {
        let fields = self
            .fields
            .get(&spec_id)
            .ok_or_else(|| exec_datafusion_err!("Unknown Iceberg partition spec {spec_id}"))?;
        if fields.is_empty() {
            return Ok(vec![]);
        }
        let file: RowLevelFileMetadata =
            serde_json::from_str(json).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut columns = Vec::with_capacity(fields.len());
        for (index, ty) in fields {
            let Some(value) = file.partition.get(*index) else {
                return exec_err!("Missing Iceberg partition value {index} for spec {spec_id}");
            };
            let value = to_scalar(
                value.as_ref().unwrap_or(&Literal::Null),
                &Type::Primitive(ty.clone()),
            )?;
            columns.push(value.to_array()?);
        }
        let converter = RowConverter::new(
            columns
                .iter()
                .map(|col| SortField::new(col.data_type().clone()))
                .collect(),
        )?;
        Ok(converter
            .convert_columns(&columns)?
            .row(0)
            .as_ref()
            .to_vec())
    }
}

impl Display for IcebergSourcePartitionExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "iceberg_source_partition({}, {})",
            self.inputs[0], self.inputs[1]
        )
    }
}

impl PhysicalExpr for IcebergSourcePartitionExpr {
    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn nullable(&self, schema: &Schema) -> Result<bool> {
        Ok(self.inputs[0].nullable(schema)? || self.inputs[1].nullable(schema)?)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let ids = self.inputs[0]
            .evaluate(batch)?
            .into_array(batch.num_rows())?;
        let files = self.inputs[1]
            .evaluate(batch)?
            .into_array(batch.num_rows())?;
        let (Some(ids), Some(files)) = (
            ids.as_primitive_opt::<Int32Type>(),
            files.as_string_opt::<i32>(),
        ) else {
            return exec_err!("Iceberg source partition requires Int32 spec IDs and Utf8 metadata");
        };
        let mut keys = HashMap::new();
        let mut output = BinaryBuilder::new();
        // Repeated rows share a metadata string. Decode each distinct value once per batch.
        for (id, file) in ids.iter().zip(files.iter()) {
            if let (Some(id), Some(file)) = (id, file) {
                let key = match keys.entry((id, file)) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(self.key(id, file)?),
                };
                output.append_value(key);
            } else {
                output.append_null();
            }
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.inputs.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self::from_parts(&children, self.fields.clone())?))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}
