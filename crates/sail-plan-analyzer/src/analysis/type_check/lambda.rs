// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::graph::{
    DataType, DataTypeId, Deferred, ExpressionId, ExpressionKind, Field, FunctionCall,
    HigherOrderSignature, LambdaId, LambdaParameter, PlanGraph, SymbolId,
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

fn clone_hof_call_at(graph: &PlanGraph, i: usize) -> Option<FunctionCall> {
    let ExpressionKind::FunctionCall(call) = &graph.expressions()[i].kind else {
        return None;
    };
    match call_higher_order_signature(call) {
        HigherOrderSignature::None => None,
        _ => Some(call.clone()),
    }
}

pub(crate) fn infer_lambda_parameter_fields(
    graph: &mut PlanGraph,
    int32_type: DataTypeId,
    null_type: DataTypeId,
    known: &mut Vec<(LambdaId, Field)>,
) -> bool {
    let mut updates = Vec::new();
    let expr_len = graph.expressions().len();
    let mut i = 0;
    while i < expr_len {
        if let Some(call) = clone_hof_call_at(graph, i) {
            collect_hof_updates_for_call(graph, &call, int32_type, &mut updates);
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

enum WidenAccTask {
    Visit(DataTypeId, u32),
    BuildList(Field),
    BuildLargeList(Field),
    BuildFixedSizeList(Field, i32),
    BuildStruct(Vec<Field>),
    BuildMap(SymbolId, Field, Field, bool),
}

fn push_widen_struct_tasks(fields: &[Field], next_fuel: u32, tasks: &mut Vec<WidenAccTask>) {
    let mut i = fields.len();
    while i > 0 {
        i -= 1;
        tasks.push(WidenAccTask::Visit(fields[i].data_type, next_fuel));
    }
}

fn rebuild_widened_struct_fields(
    fields: Vec<Field>,
    results: &mut Vec<DataTypeId>,
) -> Option<Vec<Field>> {
    let n = fields.len();
    if results.len() < n {
        return None;
    }
    let base = results.len() - n;
    let mut out = Vec::with_capacity(n);
    let mut i = 0usize;
    while i < n {
        let f = &fields[i];
        out.push(Field {
            name: f.name,
            data_type: results[base + i],
            nullable: true,
            metadata: f.metadata.clone(),
        });
        i += 1;
    }
    results.truncate(base);
    Some(out)
}

fn widen_accumulator_data_type(
    graph: &mut PlanGraph,
    root_dt_id: DataTypeId,
    root_fuel: u32,
) -> Option<DataTypeId> {
    let mut tasks = vec![WidenAccTask::Visit(root_dt_id, root_fuel)];
    let mut results: Vec<DataTypeId> = Vec::new();
    while let Some(task) = tasks.pop() {
        match task {
            WidenAccTask::Visit(dt_id, fuel) => {
                if fuel == 0 {
                    results.push(dt_id);
                    continue;
                }
                let dt = graph.data_type(dt_id)?.clone();
                let next_fuel = fuel - 1;
                match dt {
                    DataType::List { item } => {
                        let item_dt = item.data_type;
                        tasks.push(WidenAccTask::BuildList(item));
                        tasks.push(WidenAccTask::Visit(item_dt, next_fuel));
                    }
                    DataType::LargeList { item } => {
                        let item_dt = item.data_type;
                        tasks.push(WidenAccTask::BuildLargeList(item));
                        tasks.push(WidenAccTask::Visit(item_dt, next_fuel));
                    }
                    DataType::FixedSizeList { item, length } => {
                        let item_dt = item.data_type;
                        tasks.push(WidenAccTask::BuildFixedSizeList(item, length));
                        tasks.push(WidenAccTask::Visit(item_dt, next_fuel));
                    }
                    DataType::Struct { fields } => {
                        let f_slice = fields.clone();
                        tasks.push(WidenAccTask::BuildStruct(fields));
                        push_widen_struct_tasks(f_slice.as_slice(), next_fuel, &mut tasks);
                    }
                    DataType::Map {
                        entry_name,
                        key,
                        value,
                        keys_sorted,
                    } => {
                        let key_dt = key.data_type;
                        let val_dt = value.data_type;
                        tasks.push(WidenAccTask::BuildMap(entry_name, key, value, keys_sorted));
                        tasks.push(WidenAccTask::Visit(val_dt, next_fuel));
                        tasks.push(WidenAccTask::Visit(key_dt, next_fuel));
                    }
                    _ => {
                        results.push(dt_id);
                    }
                }
            }
            WidenAccTask::BuildList(item) => {
                let item_dt = results.pop()?;
                let new_id = graph
                    .add_data_type(DataType::List {
                        item: Field {
                            name: item.name,
                            data_type: item_dt,
                            nullable: true,
                            metadata: item.metadata,
                        },
                    })
                    .ok()?;
                results.push(new_id);
            }
            WidenAccTask::BuildLargeList(item) => {
                let item_dt = results.pop()?;
                let new_id = graph
                    .add_data_type(DataType::LargeList {
                        item: Field {
                            name: item.name,
                            data_type: item_dt,
                            nullable: true,
                            metadata: item.metadata,
                        },
                    })
                    .ok()?;
                results.push(new_id);
            }
            WidenAccTask::BuildFixedSizeList(item, length) => {
                let item_dt = results.pop()?;
                let new_id = graph
                    .add_data_type(DataType::FixedSizeList {
                        item: Field {
                            name: item.name,
                            data_type: item_dt,
                            nullable: true,
                            metadata: item.metadata,
                        },
                        length,
                    })
                    .ok()?;
                results.push(new_id);
            }
            WidenAccTask::BuildStruct(fields) => {
                let out = rebuild_widened_struct_fields(fields, &mut results)?;
                let new_id = graph.add_data_type(DataType::Struct { fields: out }).ok()?;
                results.push(new_id);
            }
            WidenAccTask::BuildMap(entry_name, key, value, keys_sorted) => {
                let val_dt = results.pop()?;
                let key_dt = results.pop()?;
                let new_id = graph
                    .add_data_type(DataType::Map {
                        entry_name,
                        key: Field {
                            name: key.name,
                            data_type: key_dt,
                            nullable: key.nullable,
                            metadata: key.metadata,
                        },
                        value: Field {
                            name: value.name,
                            data_type: val_dt,
                            nullable: true,
                            metadata: value.metadata,
                        },
                        keys_sorted,
                    })
                    .ok()?;
                results.push(new_id);
            }
        }
    }
    results.pop()
}

fn widen_accumulator_field(graph: &mut PlanGraph, field: &Field) -> Field {
    let data_type = match widen_accumulator_data_type(graph, field.data_type, 64) {
        Some(dt) => dt,
        None => field.data_type,
    };
    Field {
        name: field.name,
        data_type,
        nullable: true,
        metadata: field.metadata.clone(),
    }
}

fn collect_hof_updates_for_call(
    graph: &mut PlanGraph,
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
                && let Some(mut left_element) =
                    extract_list_element_field(graph, args[0].expression)
                && let Some(mut right_element) =
                    extract_list_element_field(graph, args[1].expression)
            {
                left_element.nullable = true;
                right_element.nullable = true;
                updates.push((args[2].expression, vec![left_element, right_element]));
            }
        }
        HigherOrderSignature::Aggregate => {
            if (args.len() == 3 || args.len() == 4)
                && let Some(element) = extract_list_element_field(graph, args[0].expression)
                && let Some(init_field) = clone_expression_field(graph, args[1].expression)
            {
                let acc_init = widen_accumulator_field(graph, &init_field);
                updates.push((args[2].expression, vec![acc_init.clone(), element]));
                if args.len() == 4 {
                    let accumulator_field = match clone_expression_field(graph, args[2].expression)
                    {
                        Some(field) => widen_accumulator_field(graph, &field),
                        None => acc_init,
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
