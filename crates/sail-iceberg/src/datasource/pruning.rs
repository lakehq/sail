// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, BooleanArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, SchemaRef};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion_common::pruning::PruningStatistics;
use datafusion_common::{Column, Result, ScalarValue};
use datafusion_expr::Expr;
use serde::{Deserialize, Serialize};

use crate::datasource::partition_defaults::IdentityPartitionDefaults;
use crate::datasource::predicate::Predicate;
use crate::datasource::type_converter::iceberg_field_id;
use crate::spec::{
    DataFile, Literal, ManifestContentType, ManifestList, PartitionSpec, PrimitiveLiteral,
    PrimitiveType, Schema, Transform, Type,
};
use crate::utils::conversions::to_scalar;

pub fn prune_files(
    filters: &[Expr],
    limit: Option<usize>,
    files: Vec<DataFile>,
    iceberg_schema: &Schema,
) -> (Vec<DataFile>, Option<Vec<bool>>) {
    if filters.is_empty() && limit.is_none() {
        return (files, None);
    }
    let predicate = Predicate::conjunction(iceberg_schema, filters);
    let mask = files
        .iter()
        .map(|file| predicate.file(file, None).may_match())
        .collect::<Vec<_>>();
    let mut rows = 0u64;
    let kept = files
        .into_iter()
        .zip(&mask)
        .filter_map(|(file, keep)| {
            if !keep || limit.is_some_and(|limit| rows >= limit as u64) {
                return None;
            }
            rows = rows.saturating_add(file.record_count());
            Some(file)
        })
        .collect();
    (kept, Some(mask))
}

pub fn prune_manifests_by_partition_summaries<'a>(
    manifest_list: &'a ManifestList,
    table_schema: &Schema,
    partition_specs: &HashMap<i32, PartitionSpec>,
    filters: &[Expr],
) -> Vec<&'a crate::spec::manifest_list::ManifestFile> {
    let predicate = Predicate::conjunction(table_schema, filters);
    manifest_list
        .entries()
        .iter()
        .filter(|manifest| manifest.content == ManifestContentType::Data)
        .filter(|manifest| {
            let Some(spec) = partition_specs.get(&manifest.partition_spec_id) else {
                return true;
            };
            manifest
                .partitions
                .as_ref()
                .is_none_or(|summaries| predicate.manifest(spec, summaries).may_match())
        })
        .collect()
}

pub fn prune_data_files_by_partition_values(
    files: Vec<DataFile>,
    table_schema: &Schema,
    partition_spec: &PartitionSpec,
    filters: &[Expr],
) -> Vec<DataFile> {
    let predicate = Predicate::conjunction(table_schema, filters);
    files
        .into_iter()
        .filter(|file| {
            predicate
                .partition(partition_spec, &file.partition)
                .may_match()
        })
        .collect()
}

/// Serializable primitive bound preserving exact Iceberg type and bit pattern across JSON.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PruneBound {
    pub r#type: PrimitiveType,
    #[serde(with = "crate::utils::literal_serde")]
    pub literal: PrimitiveLiteral,
}

impl PartialOrd for PruneBound {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PruneBound {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.r#type
            .to_string()
            .cmp(&other.r#type.to_string())
            .then_with(|| self.literal.cmp(&other.literal))
    }
}

impl PruneBound {
    fn to_arrow_scalar(&self, target_type: &DataType) -> Option<ScalarValue> {
        let scalar = to_scalar(
            &Literal::Primitive(self.literal.clone()),
            &Type::Primitive(self.r#type.clone()),
        )
        .ok()?;
        cast_scalar_for_pruning(scalar, target_type)
    }
}

/// Compact per-DataFile metadata (partition constants + Field-ID column bounds/counts)
/// enabling Tier 1 whole-file skipping on dynamic filters with zero Parquet footer I/O.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DataFilePruneMeta {
    pub record_count: u64,
    #[serde(default, skip_serializing_if = "IdentityPartitionDefaults::is_empty")]
    pub identity_partitions: IdentityPartitionDefaults,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub identity_primitive_partitions: BTreeMap<i32, Option<PruneBound>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub lower_bounds: BTreeMap<i32, PruneBound>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub upper_bounds: BTreeMap<i32, PruneBound>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub null_value_counts: BTreeMap<i32, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub nan_value_counts: BTreeMap<i32, u64>,
}

impl DataFilePruneMeta {
    pub fn from_data_file(
        file: &DataFile,
        specs: &[PartitionSpec],
        iceberg_schema: Option<&Schema>,
    ) -> Self {
        let identity_partitions = iceberg_schema
            .and_then(|schema| IdentityPartitionDefaults::from_file(file, specs, schema).ok())
            .unwrap_or_default();
        let mut identity_primitive_partitions = BTreeMap::new();
        if let Some(spec) = specs
            .iter()
            .find(|spec| spec.spec_id() == file.partition_spec_id)
        {
            for (index, pf) in spec.fields().iter().enumerate() {
                if pf.transform != Transform::Identity {
                    continue;
                }
                let Some(val_opt) = file.partition.get(index) else {
                    continue;
                };
                match val_opt {
                    None | Some(Literal::Null) => {
                        identity_primitive_partitions.insert(pf.source_id, None);
                    }
                    Some(Literal::Primitive(prim)) => {
                        let prim_ty = iceberg_schema
                            .and_then(|s| s.field_by_id(pf.source_id))
                            .and_then(|f| match f.field_type.as_ref() {
                                Type::Primitive(pt) => Some(pt.clone()),
                                _ => None,
                            })
                            .unwrap_or_else(|| infer_primitive_type(prim));
                        identity_primitive_partitions.insert(
                            pf.source_id,
                            Some(PruneBound {
                                r#type: prim_ty,
                                literal: prim.clone(),
                            }),
                        );
                    }
                    Some(_) => {}
                }
            }
        }
        let lower_bounds = file
            .lower_bounds
            .iter()
            .map(|(&id, d)| {
                (
                    id,
                    PruneBound {
                        r#type: d.r#type.clone(),
                        literal: d.literal.clone(),
                    },
                )
            })
            .collect();
        let upper_bounds = file
            .upper_bounds
            .iter()
            .map(|(&id, d)| {
                (
                    id,
                    PruneBound {
                        r#type: d.r#type.clone(),
                        literal: d.literal.clone(),
                    },
                )
            })
            .collect();
        let null_value_counts = file
            .null_value_counts
            .iter()
            .map(|(&id, &c)| (id, c))
            .collect();
        let nan_value_counts = file
            .nan_value_counts
            .iter()
            .map(|(&id, &c)| (id, c))
            .collect();
        Self {
            record_count: file.record_count,
            identity_partitions,
            identity_primitive_partitions,
            lower_bounds,
            upper_bounds,
            null_value_counts,
            nan_value_counts,
        }
    }

    pub fn with_fallback_defaults(mut self, defaults: &IdentityPartitionDefaults) -> Self {
        if self.identity_partitions.is_empty() && !defaults.is_empty() {
            self.identity_partitions = defaults.clone();
        }
        self
    }
}

fn infer_primitive_type(prim: &PrimitiveLiteral) -> PrimitiveType {
    match prim {
        PrimitiveLiteral::Boolean(_) => PrimitiveType::Boolean,
        PrimitiveLiteral::Int(_) => PrimitiveType::Int,
        PrimitiveLiteral::Long(_) => PrimitiveType::Long,
        PrimitiveLiteral::Float(_) => PrimitiveType::Float,
        PrimitiveLiteral::Double(_) => PrimitiveType::Double,
        PrimitiveLiteral::Int128(_) => PrimitiveType::Decimal {
            precision: 38,
            scale: 0,
        },
        PrimitiveLiteral::String(_) => PrimitiveType::String,
        PrimitiveLiteral::UInt128(_) => PrimitiveType::Uuid,
        PrimitiveLiteral::Binary(_) => PrimitiveType::Binary,
    }
}

fn is_order_preserving_cast(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    matches!(
        (from, to),
        (
            DataType::Int8,
            DataType::Int16 | DataType::Int32 | DataType::Int64
        ) | (DataType::Int16, DataType::Int32 | DataType::Int64)
            | (DataType::Int32, DataType::Int64)
            | (DataType::Float32, DataType::Float64)
            | (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            | (
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            )
    ) || matches!(
        (from, to),
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) if p1 <= p2 && s1 == s2
    ) || matches!(
        (from, to),
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) if u1 == u2 && tz1.is_some() == tz2.is_some()
    )
}

fn cast_scalar_for_pruning(scalar: ScalarValue, target_type: &DataType) -> Option<ScalarValue> {
    if &scalar.data_type() == target_type {
        return Some(scalar);
    }
    if scalar.is_null() {
        return ScalarValue::try_new_null(target_type).ok();
    }
    if !is_order_preserving_cast(&scalar.data_type(), target_type) {
        return None;
    }
    let arr = scalar.to_array_of_size(1).ok()?;
    let casted = datafusion::arrow::compute::cast(&arr, target_type).ok()?;
    ScalarValue::try_from_array(&casted, 0).ok()
}

fn is_nan_scalar(scalar: &ScalarValue) -> bool {
    matches!(scalar, ScalarValue::Float32(Some(v)) if v.is_nan())
        || matches!(scalar, ScalarValue::Float64(Some(v)) if v.is_nan())
}

struct IcebergFilePruningStatistics<'a> {
    files: &'a [Option<&'a DataFilePruneMeta>],
    file_schema: &'a SchemaRef,
}

impl<'a> IcebergFilePruningStatistics<'a> {
    fn resolve_field(&self, column: &Column) -> Option<(&Field, i32)> {
        let field = self
            .file_schema
            .field_with_name(&column.name)
            .ok()
            .or_else(|| {
                self.file_schema
                    .fields()
                    .iter()
                    .find(|f| f.name().eq_ignore_ascii_case(&column.name))
                    .map(Arc::as_ref)
            })?;
        // Nested struct/list/map pruning is left unknown here; only primitive leaves are bound.
        if matches!(
            field.data_type(),
            DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _)
        ) {
            return None;
        }
        let field_id = iceberg_field_id(field).ok().flatten()?;
        Some((field, field_id))
    }

    fn identity_partition_scalar(
        meta: &DataFilePruneMeta,
        field_id: i32,
        target_type: &DataType,
    ) -> Option<Option<ScalarValue>> {
        if let Ok(Some(decoded)) = meta.identity_partitions.decode_scalar(field_id) {
            if decoded.is_null() {
                return Some(None);
            }
            return cast_scalar_for_pruning(decoded, target_type).map(Some);
        }
        if let Some(bound_opt) = meta.identity_primitive_partitions.get(&field_id) {
            return match bound_opt {
                None => Some(None),
                Some(bound) => bound.to_arrow_scalar(target_type).map(Some),
            };
        }
        None
    }

    fn bound_values(&self, column: &Column, is_min: bool) -> Option<ArrayRef> {
        let (field, field_id) = self.resolve_field(column)?;
        let target_type = field.data_type();
        let is_floating = target_type.is_floating();
        let mut scalars = Vec::with_capacity(self.files.len());
        let mut any_known = false;

        for meta_opt in self.files {
            let Some(meta) = *meta_opt else {
                scalars.push(ScalarValue::try_new_null(target_type).ok()?);
                continue;
            };
            if let Some(part_val) = Self::identity_partition_scalar(meta, field_id, target_type) {
                match part_val {
                    None => {
                        scalars.push(ScalarValue::try_new_null(target_type).ok()?);
                    }
                    Some(s) if is_nan_scalar(&s) => {
                        scalars.push(ScalarValue::try_new_null(target_type).ok()?);
                    }
                    Some(s) => {
                        any_known = true;
                        scalars.push(s);
                    }
                }
                continue;
            }
            if is_floating && meta.nan_value_counts.get(&field_id) != Some(&0) {
                scalars.push(ScalarValue::try_new_null(target_type).ok()?);
                continue;
            }
            let map = if is_min {
                &meta.lower_bounds
            } else {
                &meta.upper_bounds
            };
            if let Some(bound) = map.get(&field_id)
                && let Some(s) = bound.to_arrow_scalar(target_type)
                && !is_nan_scalar(&s)
            {
                any_known = true;
                scalars.push(s);
            } else {
                scalars.push(ScalarValue::try_new_null(target_type).ok()?);
            }
        }

        if !any_known {
            return None;
        }
        ScalarValue::iter_to_array(scalars).ok()
    }
}

impl PruningStatistics for IcebergFilePruningStatistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.bound_values(column, true)
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.bound_values(column, false)
    }

    fn num_containers(&self) -> usize {
        self.files.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let (field, field_id) = self.resolve_field(column)?;
        let target_type = field.data_type();
        let mut counts = Vec::with_capacity(self.files.len());
        let mut any_known = false;
        for meta_opt in self.files {
            let Some(meta) = *meta_opt else {
                counts.push(None);
                continue;
            };
            if let Some(part_val) = Self::identity_partition_scalar(meta, field_id, target_type) {
                any_known = true;
                counts.push(Some(if part_val.is_none() {
                    meta.record_count
                } else {
                    0
                }));
                continue;
            }
            if let Some(&c) = meta.null_value_counts.get(&field_id) {
                any_known = true;
                counts.push(Some(c));
            } else {
                counts.push(None);
            }
        }
        any_known.then(|| Arc::new(UInt64Array::from(counts)) as ArrayRef)
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let counts: Vec<Option<u64>> = self
            .files
            .iter()
            .map(|m| m.map(|meta| meta.record_count))
            .collect();
        if counts.iter().all(Option::is_none) {
            return None;
        }
        Some(Arc::new(UInt64Array::from(counts)))
    }

    fn contained(
        &self,
        _column: &Column,
        _values: &std::collections::HashSet<ScalarValue>,
    ) -> Option<BooleanArray> {
        None
    }
}

/// Fast-path check whether a physical predicate currently simplifies to `always_true`
/// (e.g. an unpopulated `DynamicFilterPhysicalExpr [ true ]`).
pub fn is_iceberg_pruning_always_true(
    file_schema: &SchemaRef,
    predicate: &Arc<dyn PhysicalExpr>,
) -> bool {
    PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(file_schema))
        .try_build(Arc::clone(predicate))
        .map(|pp| pp.always_true())
        .unwrap_or(true)
}

/// Evaluates DataFusion `PruningPredicate` (including `[min, max]`, `InList`, and
/// `KeyRangeBitmap` dynamic filters) against Iceberg `DataFilePruneMeta` entries.
pub fn prune_iceberg_files_by_physical_predicate(
    files: &[Option<&DataFilePruneMeta>],
    file_schema: &SchemaRef,
    predicate: &Arc<dyn PhysicalExpr>,
) -> Result<Vec<bool>> {
    if files.is_empty() {
        return Ok(vec![]);
    }
    let Ok(pruning_predicate) = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(file_schema))
        .try_build(Arc::clone(predicate))
    else {
        return Ok(vec![true; files.len()]);
    };
    if pruning_predicate.always_true() {
        return Ok(vec![true; files.len()]);
    }
    let stats = IcebergFilePruningStatistics { files, file_schema };
    Ok(pruning_predicate
        .prune(&stats)
        .unwrap_or_else(|_| vec![true; files.len()]))
}
