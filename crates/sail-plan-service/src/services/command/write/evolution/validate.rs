// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use arrow_schema::Schema;
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_logical_plan::row_level::{evolve_row_level_field, evolved_new_field};
use sail_plan_analyzer::analysis::evolve_target_schema;
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_core::graph::{
    DataType as GraphDataType, DataTypeId, Field as GraphField, Origin, PlanContext, PlanGraph,
    SymbolId, SymbolTable, UnionField,
};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::services::command::write::assignment::{
    list_element_field, map_fields, validate_store_assignment_type_with_evolution,
};
use crate::services::command::write::merge::clause::{are_merge_names_equal, merge_name_key};

#[derive(Clone, Copy)]
pub(crate) enum MergePathIndex {
    Source,
    Canonical,
    Short,
}

#[derive(Clone, Copy)]
pub(crate) enum MergeAssignmentKind {
    Star { update: bool, insert: bool },
    Explicit,
}

#[derive(Clone, Copy)]
pub(crate) struct MergeEvolutionAssignment {
    pub kind: MergeAssignmentKind,
    pub allow_missing_fields: bool,
}

pub(crate) fn resolve_merge_star_fields(
    fields: &mut Vec<Field>,
    source_schema: &Schema,
    source_names: &[String],
    with_schema_evolution: bool,
    evolution: Option<(&Schema, MergeAssignmentKind)>,
    config: &ServicePlanConfig,
) -> PlanServiceResult<()> {
    let (original, star_kind) = evolution.unzip();
    let widen_types = original.is_some();
    if widen_types {
        let mut seen = HashSet::with_capacity(source_names.len());
        for (name, field) in source_names.iter().zip(source_schema.fields()) {
            validate_merge_field_paths(
                field.data_type(),
                name,
                &mut seen,
                MergePathIndex::Source,
                config.case_sensitive,
                false,
            )?;
        }
    }
    for (index, target_field) in fields.iter_mut().enumerate() {
        let Some(source_index) = source_names.iter().position(|source_name| {
            are_merge_names_equal(source_name, target_field.name(), config.case_sensitive)
        }) else {
            if with_schema_evolution
                || ColumnFeatures::from_field(target_field)
                    .generation_expression()
                    .is_some()
                || ColumnFeatures::from_field(target_field)
                    .identity()
                    .is_some()
            {
                continue;
            }
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve source column `{}` for MERGE * action without schema evolution",
                target_field.name()
            )));
        };
        let source_field = source_schema.field(source_index);
        if original.is_some_and(|schema| index >= schema.fields().len())
            && &source_names[source_index] != target_field.name()
        {
            return Err(PlanServiceError::InvalidInput(format!(
                "Ambiguous new MERGE field `{}`",
                target_field.name()
            )));
        }
        if with_schema_evolution
            && (!widen_types || &source_names[source_index] == target_field.name())
        {
            if let Some(initial) = original.and_then(|schema| schema.fields().get(index)) {
                validate_merge_added_names(
                    initial.data_type(),
                    target_field.data_type(),
                    source_field.data_type(),
                    config.case_sensitive,
                )?;
            }
            *target_field = evolve_row_level_field(
                target_field,
                source_field,
                config.case_sensitive,
                widen_types,
            )?;
        }
        validate_store_assignment_type_with_evolution(
            source_field.data_type(),
            target_field.data_type(),
            target_field.name(),
            config,
            star_kind.map(|kind| MergeEvolutionAssignment {
                kind,
                allow_missing_fields: config.merge_nested_type_coercion,
            }),
        )?;
    }
    if with_schema_evolution {
        for (name, field) in source_names.iter().zip(source_schema.fields()) {
            if !fields
                .iter()
                .any(|target| are_merge_names_equal(target.name(), name, config.case_sensitive))
            {
                let added = if widen_types {
                    evolved_new_field(field)
                } else {
                    field.as_ref().clone().with_nullable(true)
                };
                fields.push(added.with_name(name));
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_merge_field_paths(
    data_type: &DataType,
    path: &str,
    seen: &mut HashSet<String>,
    index: MergePathIndex,
    case_sensitive: bool,
    reject_small_int: bool,
) -> PlanServiceResult<()> {
    if reject_small_int
        && matches!(index, MergePathIndex::Canonical)
        && matches!(data_type, DataType::Int8 | DataType::Int16)
    {
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot add Iceberg MERGE column `{path}` with type {data_type}. Cast the source field to INT"
        )));
    }
    if !seen.insert(merge_name_key(path, case_sensitive)) {
        return Err(PlanServiceError::InvalidInput(format!(
            "Ambiguous source column `{path}` for MERGE schema evolution"
        )));
    }
    let data_type = if matches!(index, MergePathIndex::Short) {
        list_element_field(data_type)
            .map(|f| f.data_type())
            .or_else(|| map_fields(data_type).map(|(_, value)| value.data_type()))
            .filter(|ty| matches!(ty, DataType::Struct(_)))
            .unwrap_or(data_type)
    } else {
        data_type
    };
    if let DataType::Struct(fields) = data_type {
        for field in fields {
            validate_merge_field_paths(
                field.data_type(),
                &format!("{path}.{}", field.name()),
                seen,
                index,
                case_sensitive,
                reject_small_int,
            )?;
        }
    } else if let Some(element) = list_element_field(data_type) {
        validate_merge_field_paths(
            element.data_type(),
            &format!("{path}.element"),
            seen,
            index,
            case_sensitive,
            reject_small_int,
        )?;
    } else if let Some((key, value)) = map_fields(data_type) {
        validate_merge_field_paths(
            key.data_type(),
            &format!("{path}.key"),
            seen,
            index,
            case_sensitive,
            reject_small_int,
        )?;
        validate_merge_field_paths(
            value.data_type(),
            &format!("{path}.value"),
            seen,
            index,
            case_sensitive,
            reject_small_int,
        )?;
    }
    Ok(())
}

pub(crate) fn validate_merge_added_names(
    original: &DataType,
    current: &DataType,
    candidate: &DataType,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let (DataType::Struct(old), DataType::Struct(fields), DataType::Struct(incoming)) =
        (original, current, candidate)
    else {
        return Ok(());
    };
    for child in incoming {
        let Some(existing) = fields
            .iter()
            .find(|f| are_merge_names_equal(f.name(), child.name(), case_sensitive))
        else {
            continue;
        };
        if let Some((_, initial)) = old.find(existing.name()) {
            validate_merge_added_names(
                initial.data_type(),
                existing.data_type(),
                child.data_type(),
                case_sensitive,
            )?;
        } else if existing.name() != child.name() {
            return Err(PlanServiceError::InvalidInput(format!(
                "Ambiguous new MERGE fields `{}` and `{}`",
                existing.name(),
                child.name()
            )));
        }
    }
    Ok(())
}

pub(crate) fn validate_portable_schema_evolution(
    target_schema: &Schema,
    proposed_fields: &[Field],
    plan_context: PlanContext,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let mut graph = PlanGraph::from_empty(plan_context, true, Origin::none());
    let proposed_schema = Schema::new(
        proposed_fields
            .iter()
            .cloned()
            .map(Arc::new)
            .collect::<Vec<_>>(),
    );
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let target_portable = schema_from_arrow(&mut symbols, &mut data_types, target_schema)?;
    let proposed_portable = schema_from_arrow(&mut symbols, &mut data_types, &proposed_schema)?;
    for i in 0..symbols.len() {
        let sym = SymbolId(i as u32);
        if let Some(text) = symbols.get(sym) {
            graph
                .intern_symbol(text)
                .map_err(|e| PlanServiceError::Backend(e.into()))?;
        }
    }
    let mut dt_map = Vec::with_capacity(data_types.len());
    for dt in data_types {
        let remapped = remap_portable_data_type(dt, &dt_map);
        let id = graph
            .add_data_type(remapped)
            .map_err(|e| PlanServiceError::Backend(e.into()))?;
        dt_map.push(id);
    }
    let target_fields: Vec<GraphField> = target_portable
        .fields
        .iter()
        .map(|f| remap_portable_field_types(f, &dt_map))
        .collect();
    let proposed_portable_fields: Vec<GraphField> = proposed_portable
        .fields
        .iter()
        .map(|f| remap_portable_field_types(f, &dt_map))
        .collect();
    let _ = evolve_target_schema(
        &mut graph,
        &target_fields,
        &proposed_portable_fields,
        case_sensitive,
        true,
    )
    .map_err(|e| PlanServiceError::Backend(e.into()))?;
    Ok(())
}

fn remap_portable_data_type(dt: GraphDataType, dt_map: &[DataTypeId]) -> GraphDataType {
    match dt {
        GraphDataType::List { item } => GraphDataType::List {
            item: remap_portable_field_types(&item, dt_map),
        },
        GraphDataType::LargeList { item } => GraphDataType::LargeList {
            item: remap_portable_field_types(&item, dt_map),
        },
        GraphDataType::FixedSizeList { item, length } => GraphDataType::FixedSizeList {
            item: remap_portable_field_types(&item, dt_map),
            length,
        },
        GraphDataType::Struct { fields } => GraphDataType::Struct {
            fields: fields
                .iter()
                .map(|f| remap_portable_field_types(f, dt_map))
                .collect(),
        },
        GraphDataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => GraphDataType::Map {
            entry_name,
            key: remap_portable_field_types(&key, dt_map),
            value: remap_portable_field_types(&value, dt_map),
            keys_sorted,
        },
        GraphDataType::Dictionary { key, value } => GraphDataType::Dictionary {
            key: dt_map.get(key.0 as usize).copied().unwrap_or(key),
            value: dt_map.get(value.0 as usize).copied().unwrap_or(value),
        },
        GraphDataType::Union { fields, mode } => GraphDataType::Union {
            fields: fields
                .into_iter()
                .map(|uf| UnionField {
                    tag: uf.tag,
                    field: remap_portable_field_types(&uf.field, dt_map),
                })
                .collect(),
            mode,
        },
        other => other,
    }
}

fn remap_portable_field_types(field: &GraphField, dt_map: &[DataTypeId]) -> GraphField {
    let mut mapped = field.clone();
    if let Some(&mapped_dt) = dt_map.get(field.data_type.0 as usize) {
        mapped.data_type = mapped_dt;
    }
    mapped
}
