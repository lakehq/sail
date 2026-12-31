// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    DataType, DataTypeId, Field, Origin, PlanGraph, SymbolId, SymbolTable,
};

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
        field_name: SymbolId,
        target: DataTypeId,
        proposed: DataTypeId,
    },
    NestingDepthExceeded,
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

fn evolve_field_list_at(
    graph: &mut PlanGraph,
    mut fields: Vec<Field>,
    proposed_fields: &[Field],
    proposed_index: usize,
    mut changed: bool,
    case_sensitive: bool,
    allow_type_widening: bool,
    remaining_depth: u32,
) -> PlanResult<Result<EvolvedSchemaPlan, SchemaEvolutionError>> {
    if proposed_index >= proposed_fields.len() {
        return Ok(Ok(EvolvedSchemaPlan { fields, changed }));
    }
    let proposed = &proposed_fields[proposed_index];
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
                Ok((updated_type, type_changed)) => {
                    if type_changed {
                        fields[idx].data_type = updated_type;
                        changed = true;
                    }
                    evolve_field_list_at(
                        graph,
                        fields,
                        proposed_fields,
                        proposed_index + 1,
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
                proposed_index + 1,
                true,
                case_sensitive,
                allow_type_widening,
                remaining_depth,
            )
        }
    }
}

fn as_struct_fields(data_type: &DataType) -> Option<&[Field]> {
    match data_type {
        DataType::Struct { fields } => Some(fields.as_slice()),
        _ => None,
    }
}

fn as_list_item(data_type: &DataType) -> Option<&Field> {
    match data_type {
        DataType::List { item } => Some(item),
        _ => None,
    }
}

fn evolve_struct_data_type(
    graph: &mut PlanGraph,
    target_id: DataTypeId,
    target_fields: &[Field],
    proposed_fields: &[Field],
    case_sensitive: bool,
    allow_type_widening: bool,
    remaining_depth: u32,
) -> PlanResult<Result<(DataTypeId, bool), SchemaEvolutionError>> {
    match evolve_field_list(
        graph,
        target_fields,
        proposed_fields,
        case_sensitive,
        allow_type_widening,
        remaining_depth - 1,
    )? {
        Ok(evolved) => {
            if evolved.changed {
                let updated_type_id = graph.add_data_type(DataType::Struct {
                    fields: evolved.fields,
                })?;
                Ok(Ok((updated_type_id, true)))
            } else {
                Ok(Ok((target_id, false)))
            }
        }
        Err(err) => Ok(Err(err)),
    }
}

fn evolve_list_data_type(
    graph: &mut PlanGraph,
    field_name: SymbolId,
    target_id: DataTypeId,
    target_item: &Field,
    proposed_item: &Field,
    case_sensitive: bool,
    allow_type_widening: bool,
    remaining_depth: u32,
) -> PlanResult<Result<(DataTypeId, bool), SchemaEvolutionError>> {
    match evolve_data_type(
        graph,
        field_name,
        target_item.data_type,
        proposed_item.data_type,
        case_sensitive,
        allow_type_widening,
        remaining_depth - 1,
    )? {
        Ok((updated_item_type, elem_changed)) => {
            let nullable = target_item.nullable || proposed_item.nullable;
            if elem_changed || nullable != target_item.nullable {
                let mut updated = target_item.clone();
                updated.data_type = updated_item_type;
                updated.nullable = nullable;
                let updated_type_id = graph.add_data_type(DataType::List { item: updated })?;
                Ok(Ok((updated_type_id, true)))
            } else {
                Ok(Ok((target_id, false)))
            }
        }
        Err(err) => Ok(Err(err)),
    }
}

fn evolve_primitive_data_type(
    graph: &mut PlanGraph,
    field_name: SymbolId,
    target_id: DataTypeId,
    proposed_id: DataTypeId,
    target_ty: &DataType,
    proposed_ty: &DataType,
    allow_type_widening: bool,
) -> PlanResult<Result<(DataTypeId, bool), SchemaEvolutionError>> {
    if allow_type_widening && let Some(widened) = widen_primitive_type(target_ty, proposed_ty) {
        let widened_type_id = graph.add_data_type(widened)?;
        return Ok(Ok((widened_type_id, widened_type_id != target_id)));
    }
    Ok(Err(SchemaEvolutionError::IncompatibleType {
        field_name,
        target: target_id,
        proposed: proposed_id,
    }))
}

fn evolve_data_type(
    graph: &mut PlanGraph,
    field_name: SymbolId,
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
    if let (Some(target_fields), Some(proposed_fields)) =
        (as_struct_fields(&target_ty), as_struct_fields(&proposed_ty))
    {
        return evolve_struct_data_type(
            graph,
            target_id,
            target_fields,
            proposed_fields,
            case_sensitive,
            allow_type_widening,
            remaining_depth,
        );
    }
    if let (Some(t_item), Some(p_item)) = (as_list_item(&target_ty), as_list_item(&proposed_ty)) {
        return evolve_list_data_type(
            graph,
            field_name,
            target_id,
            t_item,
            p_item,
            case_sensitive,
            allow_type_widening,
            remaining_depth,
        );
    }
    evolve_primitive_data_type(
        graph,
        field_name,
        target_id,
        proposed_id,
        &target_ty,
        &proposed_ty,
        allow_type_widening,
    )
}

fn signed_integer_rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 => Some(3),
        DataType::Int64 => Some(4),
        _ => None,
    }
}

fn is_float32_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32)
}

fn is_float64_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float64)
}

fn decimal128_precision_scale(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal128 { precision, scale } => Some((*precision, *scale)),
        _ => None,
    }
}

fn widen_decimal128_pair(
    target_precision: u8,
    target_scale: i8,
    proposed_precision: u8,
    proposed_scale: i8,
) -> Option<DataType> {
    let max_scale = if target_scale >= proposed_scale {
        target_scale
    } else {
        proposed_scale
    };
    let target_int_digits = (target_precision as i16) - (target_scale as i16);
    let proposed_int_digits = (proposed_precision as i16) - (proposed_scale as i16);
    let max_int_digits = if target_int_digits >= proposed_int_digits {
        target_int_digits
    } else {
        proposed_int_digits
    };
    let needed_precision = max_int_digits + (max_scale as i16);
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

fn is_narrow_signed_int_rank(rank: Option<u8>) -> bool {
    match rank {
        Some(r) => r <= 3,
        None => false,
    }
}

fn widen_primitive_type(target: &DataType, proposed: &DataType) -> Option<DataType> {
    let target_int = signed_integer_rank(target);
    let proposed_int = signed_integer_rank(proposed);
    if let (Some(t_rank), Some(p_rank)) = (target_int, proposed_int) {
        if p_rank > t_rank {
            return Some(proposed.clone());
        }
        return None;
    }
    let can_widen_to_float64 = is_float64_type(proposed)
        && (is_float32_type(target) || is_narrow_signed_int_rank(target_int));
    if can_widen_to_float64 {
        return Some(DataType::Float64);
    }
    let target_dec = decimal128_precision_scale(target);
    let proposed_dec = decimal128_precision_scale(proposed);
    if let (Some((tp, ts)), Some((pp, ps))) = (target_dec, proposed_dec) {
        return widen_decimal128_pair(tp, ts, pp, ps);
    }
    None
}

fn find_field_index_by_name(
    symbols: &SymbolTable,
    fields: &[Field],
    name: SymbolId,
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
