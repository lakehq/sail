// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{DataType, DataTypeId, Field, Origin, PlanGraph, SymbolTable};

/// Portable schema evolution output produced by merging proposed fields into a target schema.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct EvolvedSchemaPlan {
    pub fields: Vec<Field>,
    pub changed: bool,
}

/// Portable error when a proposed schema change violates type evolution compatibility.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SchemaEvolutionError {
    IncompatibleType {
        field_name: sail_plan_core::graph::SymbolId,
        target: DataTypeId,
        proposed: DataTypeId,
    },
    NestingDepthExceeded,
}

fn find_field_index_by_name(
    symbols: &SymbolTable,
    fields: &[Field],
    name: sail_plan_core::graph::SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found = None;
    let mut i = 0usize;
    while i < fields.len() && found.is_none() {
        if symbols.matches(fields[i].name, name, case_sensitive) {
            found = Some(i);
        }
        i += 1;
    }
    found
}

fn widen_primitive_type(target: &DataType, proposed: &DataType) -> Option<DataType> {
    match (target, proposed) {
        (DataType::Int8, DataType::Int16) => Some(DataType::Int16),
        (DataType::Int8 | DataType::Int16, DataType::Int32) => Some(DataType::Int32),
        (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Int64) => {
            Some(DataType::Int64)
        }
        (DataType::Float32, DataType::Float64) => Some(DataType::Float64),
        (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Float64) => {
            Some(DataType::Float64)
        }
        (
            DataType::Decimal128 {
                precision: p1,
                scale: s1,
            },
            DataType::Decimal128 {
                precision: p2,
                scale: s2,
            },
        ) => {
            let max_scale = if *s1 >= *s2 { *s1 } else { *s2 };
            let int1 = (*p1 as i16) - (*s1 as i16);
            let int2 = (*p2 as i16) - (*s2 as i16);
            let max_int = if int1 >= int2 { int1 } else { int2 };
            let needed_precision = max_int + (max_scale as i16);
            #[expect(clippy::manual_range_contains)]
            if needed_precision <= 38 && needed_precision >= 1 {
                Some(DataType::Decimal128 {
                    precision: needed_precision as u8,
                    scale: max_scale,
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

fn evolve_data_type(
    graph: &mut PlanGraph,
    field_name: sail_plan_core::graph::SymbolId,
    target_id: DataTypeId,
    proposed_id: DataTypeId,
    case_sensitive: bool,
    allow_type_widening: bool,
    remaining_depth: u32,
) -> PlanResult<Result<(DataTypeId, bool), SchemaEvolutionError>> {
    if target_id == proposed_id {
        return Ok(Ok((target_id, false)));
    }
    if remaining_depth == 0 {
        return Ok(Err(SchemaEvolutionError::NestingDepthExceeded));
    }
    let Some(target_ty) = graph.data_type(target_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let Some(proposed_ty) = graph.data_type(proposed_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    if target_ty == proposed_ty {
        return Ok(Ok((target_id, false)));
    }
    match (target_ty, proposed_ty) {
        (
            DataType::Struct {
                fields: target_fields,
            },
            DataType::Struct {
                fields: proposed_fields,
            },
        ) => match evolve_field_list(
            graph,
            target_fields.as_slice(),
            proposed_fields.as_slice(),
            case_sensitive,
            allow_type_widening,
            remaining_depth - 1,
        )? {
            Ok(evolved) => {
                if evolved.changed {
                    let new_id = graph.add_data_type(DataType::Struct {
                        fields: evolved.fields,
                    })?;
                    Ok(Ok((new_id, true)))
                } else {
                    Ok(Ok((target_id, false)))
                }
            }
            Err(err) => Ok(Err(err)),
        },
        (DataType::List { item: t_item }, DataType::List { item: p_item }) => {
            match evolve_data_type(
                graph,
                field_name,
                t_item.data_type,
                p_item.data_type,
                case_sensitive,
                allow_type_widening,
                remaining_depth - 1,
            )? {
                Ok((new_elem, elem_changed)) => {
                    let new_null = t_item.nullable || p_item.nullable;
                    if elem_changed || new_null != t_item.nullable {
                        let mut updated = t_item;
                        updated.data_type = new_elem;
                        updated.nullable = new_null;
                        let new_id = graph.add_data_type(DataType::List { item: updated })?;
                        Ok(Ok((new_id, true)))
                    } else {
                        Ok(Ok((target_id, false)))
                    }
                }
                Err(err) => Ok(Err(err)),
            }
        }
        (t_other, p_other) => {
            if allow_type_widening && let Some(widened) = widen_primitive_type(&t_other, &p_other) {
                let new_id = graph.add_data_type(widened)?;
                return Ok(Ok((new_id, new_id != target_id)));
            }
            Ok(Err(SchemaEvolutionError::IncompatibleType {
                field_name,
                target: target_id,
                proposed: proposed_id,
            }))
        }
    }
}

fn evolve_field_list_at(
    graph: &mut PlanGraph,
    mut fields: Vec<Field>,
    proposed_fields: &[Field],
    pi: usize,
    mut changed: bool,
    case_sensitive: bool,
    allow_type_widening: bool,
    remaining_depth: u32,
) -> PlanResult<Result<EvolvedSchemaPlan, SchemaEvolutionError>> {
    if pi >= proposed_fields.len() {
        return Ok(Ok(EvolvedSchemaPlan { fields, changed }));
    }
    let proposed = &proposed_fields[pi];
    let existing_index = find_field_index_by_name(
        graph.symbols(),
        fields.as_slice(),
        proposed.name,
        case_sensitive,
    );
    match existing_index {
        Some(idx) => {
            let target_field = fields[idx].clone();
            match evolve_data_type(
                graph,
                target_field.name,
                target_field.data_type,
                proposed.data_type,
                case_sensitive,
                allow_type_widening,
                remaining_depth,
            )? {
                Ok((new_ty, ty_changed)) => {
                    if ty_changed {
                        fields[idx].data_type = new_ty;
                        changed = true;
                    }
                    evolve_field_list_at(
                        graph,
                        fields,
                        proposed_fields,
                        pi + 1,
                        changed,
                        case_sensitive,
                        allow_type_widening,
                        remaining_depth,
                    )
                }
                Err(err) => Ok(Err(err)),
            }
        }
        None => {
            let mut added = proposed.clone();
            added.nullable = true;
            fields.push(added);
            evolve_field_list_at(
                graph,
                fields,
                proposed_fields,
                pi + 1,
                true,
                case_sensitive,
                allow_type_widening,
                remaining_depth,
            )
        }
    }
}

fn evolve_field_list(
    graph: &mut PlanGraph,
    target_fields: &[Field],
    proposed_fields: &[Field],
    case_sensitive: bool,
    allow_type_widening: bool,
    remaining_depth: u32,
) -> PlanResult<Result<EvolvedSchemaPlan, SchemaEvolutionError>> {
    evolve_field_list_at(
        graph,
        target_fields.to_vec(),
        proposed_fields,
        0,
        false,
        case_sensitive,
        allow_type_widening,
        remaining_depth,
    )
}

/// Computes an evolved portable target field list by applying `proposed_fields` onto
/// `target_fields`, preserving existing field order and marking appended fields nullable.
pub fn evolve_target_schema(
    graph: &mut PlanGraph,
    target_fields: &[Field],
    proposed_fields: &[Field],
    case_sensitive: bool,
    allow_type_widening: bool,
) -> PlanResult<Result<EvolvedSchemaPlan, SchemaEvolutionError>> {
    evolve_field_list(
        graph,
        target_fields,
        proposed_fields,
        case_sensitive,
        allow_type_widening,
        32,
    )
}
