// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::graph::{
    DataType, DataTypeId, Deferred, ExpressionId, ExpressionKind, Field, FunctionCall,
    HigherOrderSignature, LambdaId, LambdaParameter, PlanGraph,
};

use crate::analysis::type_check::clone_expression_field;

pub(crate) fn collect_known_lambda_params(graph: &PlanGraph) -> Vec<(LambdaId, Field)> {
    let mut out = Vec::new();
    let expressions = graph.expressions();
    let mut i = 0;
    while i < expressions.len() {
        if let ExpressionKind::Lambda(lambda) = &expressions[i].kind {
            collect_lambda_expr_params(lambda.parameters.as_slice(), &mut out);
        }
        i += 1;
    }
    out
}

pub(crate) fn find_known_lambda_parameter(
    known: &[(LambdaId, Field)],
    id: LambdaId,
) -> Option<Field> {
    let mut i = 0;
    let mut found_idx = known.len();
    while i < known.len() {
        if known[i].0.0 == id.0 {
            found_idx = i;
        }
        i += 1;
    }
    if found_idx < known.len() {
        Some(known[found_idx].1.clone())
    } else {
        None
    }
}

pub(crate) fn infer_lambda_parameter_fields(
    graph: &mut PlanGraph,
    int32_type: DataTypeId,
    null_type: DataTypeId,
    known: &mut Vec<(LambdaId, Field)>,
) -> bool {
    let mut updates = Vec::new();
    let expressions = graph.expressions();
    let mut i = 0;
    while i < expressions.len() {
        if let ExpressionKind::FunctionCall(call) = &expressions[i].kind {
            collect_hof_updates_for_call(graph, call, int32_type, &mut updates);
        }
        i += 1;
    }
    let mut changed = false;
    let mut u = 0;
    while u < updates.len() {
        let (lambda_expression_id, param_fields) = &updates[u];
        if apply_lambda_param_update(
            graph,
            *lambda_expression_id,
            param_fields.as_slice(),
            null_type,
            known,
        ) {
            changed = true;
        }
        u += 1;
    }
    changed
}

fn collect_lambda_expr_params(params: &[LambdaParameter], out: &mut Vec<(LambdaId, Field)>) {
    let mut p = 0;
    while p < params.len() {
        let param_id = params[p].id;
        if let Deferred::Ready(field) = &params[p].field {
            upsert_known_lambda_param(out, param_id, field.clone());
        }
        p += 1;
    }
}

fn upsert_known_lambda_param(known: &mut Vec<(LambdaId, Field)>, id: LambdaId, field: Field) {
    let mut i = 0;
    let mut found = false;
    while i < known.len() && !found {
        if known[i].0 == id {
            known[i].1 = field.clone();
            found = true;
        }
        i += 1;
    }
    if !found {
        known.push((id, field));
    }
}

fn extract_list_element_field(graph: &PlanGraph, expression_id: ExpressionId) -> Option<Field> {
    let field = graph.expression_field(expression_id)?;
    let data_type = graph.data_type(field.data_type)?;
    match data_type {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => Some(item.clone()),
        _ => None,
    }
}

fn extract_map_kv_fields(graph: &PlanGraph, expression_id: ExpressionId) -> Option<(Field, Field)> {
    let field = graph.expression_field(expression_id)?;
    let data_type = graph.data_type(field.data_type)?;
    match data_type {
        DataType::Map { key, value, .. } => Some((key.clone(), value.clone())),
        _ => None,
    }
}

fn call_higher_order_signature(call: &FunctionCall) -> HigherOrderSignature {
    if let Deferred::Pending(syntax) = &call.function
        && let Deferred::Ready(capabilities) = syntax.capabilities
    {
        capabilities.higher_order_signature
    } else {
        HigherOrderSignature::None
    }
}

fn collect_hof_updates_for_call(
    graph: &PlanGraph,
    call: &FunctionCall,
    int32_type: DataTypeId,
    updates: &mut Vec<(ExpressionId, Vec<Field>)>,
) {
    let args = call.arguments.as_slice();
    match call_higher_order_signature(call) {
        HigherOrderSignature::None => {}
        HigherOrderSignature::TransformOrFilter => {
            if args.len() == 2
                && let Some(element) = extract_list_element_field(graph, args[0].expression)
            {
                let index_field = Field::new(element.name, int32_type, false);
                updates.push((args[1].expression, vec![element, index_field]));
            }
        }
        HigherOrderSignature::ExistsOrForall => {
            if args.len() == 2
                && let Some(element) = extract_list_element_field(graph, args[0].expression)
            {
                updates.push((args[1].expression, vec![element]));
            }
        }
        HigherOrderSignature::ArraySort => {
            if args.len() == 2
                && let Some(element) = extract_list_element_field(graph, args[0].expression)
            {
                updates.push((args[1].expression, vec![element.clone(), element]));
            }
        }
        HigherOrderSignature::ZipWith => {
            if args.len() == 3
                && let Some(left_element) = extract_list_element_field(graph, args[0].expression)
                && let Some(right_element) = extract_list_element_field(graph, args[1].expression)
            {
                updates.push((args[2].expression, vec![left_element, right_element]));
            }
        }
        HigherOrderSignature::Aggregate => {
            if (args.len() == 3 || args.len() == 4)
                && let Some(element) = extract_list_element_field(graph, args[0].expression)
                && let Some(init_field) = clone_expression_field(graph, args[1].expression)
            {
                updates.push((args[2].expression, vec![init_field.clone(), element]));
                if args.len() == 4 {
                    let accumulator_field = match clone_expression_field(graph, args[2].expression)
                    {
                        Some(field) => field,
                        None => init_field,
                    };
                    updates.push((args[3].expression, vec![accumulator_field]));
                }
            }
        }
        HigherOrderSignature::MapKv => {
            if args.len() == 2
                && let Some((key, value)) = extract_map_kv_fields(graph, args[0].expression)
            {
                updates.push((args[1].expression, vec![key, value]));
            }
        }
        HigherOrderSignature::MapZipWith => {
            if args.len() == 3
                && let Some((left_key, left_value)) =
                    extract_map_kv_fields(graph, args[0].expression)
                && let Some((_, right_value)) = extract_map_kv_fields(graph, args[1].expression)
            {
                updates.push((args[2].expression, vec![left_key, left_value, right_value]));
            }
        }
    }
}

fn lambda_field_changed(
    current: &Deferred<Field>,
    updated_data_type: DataTypeId,
    updated_nullable: bool,
) -> bool {
    match current {
        Deferred::Pending(_) => true,
        Deferred::Ready(previous) => {
            if previous.data_type.0 != updated_data_type.0 {
                true
            } else {
                previous.nullable != updated_nullable
            }
        }
    }
}

fn select_lambda_param_field(
    param_fields: &[Field],
    index: usize,
    null_type: DataTypeId,
) -> Option<Field> {
    if index < param_fields.len() {
        Some(param_fields[index].clone())
    } else if !param_fields.is_empty() {
        Some(Field::new(param_fields[0].name, null_type, true))
    } else {
        None
    }
}

fn apply_lambda_param_update(
    graph: &mut PlanGraph,
    lambda_expression_id: ExpressionId,
    param_fields: &[Field],
    null_type: DataTypeId,
    known: &mut Vec<(LambdaId, Field)>,
) -> bool {
    let mut changed = false;
    if let Some(slot) = graph.expression_mut(lambda_expression_id)
        && let ExpressionKind::Lambda(lambda) = &mut slot.kind
    {
        let mut p = 0;
        while p < lambda.parameters.len() {
            if let Some(mut field) = select_lambda_param_field(param_fields, p, null_type) {
                if let Some(&param_name) = lambda.parameters[p].name.last() {
                    field.name = param_name;
                }
                let field_changed = lambda_field_changed(
                    &lambda.parameters[p].field,
                    field.data_type,
                    field.nullable,
                );
                lambda.parameters[p].field = Deferred::Ready(field.clone());
                upsert_known_lambda_param(known, lambda.parameters[p].id, field);
                if field_changed {
                    changed = true;
                }
            }
            p += 1;
        }
    }
    changed
}
