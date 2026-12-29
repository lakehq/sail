// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    PendingFunctionDiscoveryItem, PendingFunctionItem, PendingPivotItem, PendingSourceItem,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    ColumnReference, CommandId, CommandKind, CompactTableBuilder, DataTypeId, Deferred,
    ExpressionFragment, ExpressionId, ExpressionKind, Field, Metadata, MetadataEntry, Origin,
    PlanGraph, PlanRoot, RelationId, RelationKind, Schema, SiteId, SnapshotSelector, SourceOption,
    SourceSyntax, SymbolId, SymbolTable, TypedValue, UnresolvedColumn, ValueStore,
};
use sail_plan_optimizer::logical::PreparedSystemCallSpec;
use sail_plan_optimizer::physical::ScanReadCandidate;

use crate::runtime::{
    CommandPrepareRequest, DecodedSourceOption, FunctionBindArgumentDescriptor,
    FunctionBindLookupRequest, FunctionDiscoverLookupRequest, PivotLookupRequest,
    ScanReadLookupRequest, SnapshotLookupSelector, SourceLookupRequest, SourceLookupSyntax,
    SourceSchemaDescriptor,
};

// --- Request Builders ---

pub(crate) fn pending_source_target(
    item: &PendingSourceItem,
) -> (
    Option<sail_plan_core::graph::RelationId>,
    Option<sail_plan_core::graph::CommandId>,
    sail_plan_core::graph::SiteId,
) {
    match item {
        PendingSourceItem::Scan { relation, site, .. }
        | PendingSourceItem::LocalRelation { relation, site, .. }
        | PendingSourceItem::Extension { relation, site, .. } => (Some(*relation), None, *site),
        PendingSourceItem::Command { command, site } => (None, Some(*command), *site),
    }
}

pub(crate) fn build_source_requests(
    graph: &PlanGraph,
    items: Vec<PendingSourceItem>,
) -> PlanResult<Vec<(PendingSourceItem, SourceLookupRequest)>> {
    let mut requests = Vec::with_capacity(items.len());
    for item in items {
        let request = build_source_request(graph, &item)?;
        requests.push((item, request));
    }
    Ok(requests)
}

pub(crate) fn build_pivot_requests(
    graph: &PlanGraph,
    items: Vec<PendingPivotItem>,
) -> PlanResult<Vec<(PendingPivotItem, PivotLookupRequest)>> {
    let mut requests = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        let item = items[i].clone();
        let pivot_fragment = graph.extract_relation_subgraph(item.relation)?;
        let req = PivotLookupRequest {
            site: item.site,
            relation: item.relation,
            origin: item.origin,
            pivot_fragment: Box::new(pivot_fragment),
        };
        requests.push((item, req));
        i += 1;
    }
    Ok(requests)
}

fn relation_origin(graph: &PlanGraph, id: sail_plan_core::graph::RelationId) -> Origin {
    match graph.relation(id) {
        Some(r) => r.origin,
        None => Origin::none(),
    }
}

fn command_origin(graph: &PlanGraph, id: sail_plan_core::graph::CommandId) -> Origin {
    match graph.command(id) {
        Some(c) => c.origin,
        None => Origin::none(),
    }
}

fn resolve_optional_symbol(
    graph: &PlanGraph,
    symbol: Option<SymbolId>,
    origin: Origin,
) -> PlanResult<Option<String>> {
    match symbol {
        Some(symbol) => Ok(Some(graph.require_symbol_owned(symbol, origin)?)),
        None => Ok(None),
    }
}

fn build_optional_source_schema_descriptor(
    graph: &PlanGraph,
    schema: &Option<Schema>,
) -> PlanResult<Option<SourceSchemaDescriptor>> {
    match schema {
        Some(s) => Ok(Some(build_source_schema_descriptor(graph, s)?)),
        None => Ok(None),
    }
}

fn build_source_lookup_syntax(
    graph: &PlanGraph,
    relation: RelationId,
    syntax: &SourceSyntax,
    origin: Origin,
) -> PlanResult<SourceLookupSyntax> {
    match syntax {
        SourceSyntax::NamedTable { name, options } => Ok(SourceLookupSyntax::NamedTable {
            name: build_symbol_list(graph, name.as_slice())?,
            options: build_options(graph, options.as_slice())?,
        }),
        SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            is_streaming,
            ..
        } => {
            let format = resolve_optional_symbol(graph, *format, origin)?;
            let schema = build_optional_source_schema_descriptor(graph, schema)?;
            Ok(SourceLookupSyntax::DataSource {
                format,
                schema,
                paths: build_symbol_list(graph, paths.as_slice())?,
                options: build_options(graph, options.as_slice())?,
                is_streaming: *is_streaming,
            })
        }
        SourceSyntax::TableFunction {
            name,
            arguments,
            options,
        } => {
            let mut argument_names = Vec::with_capacity(arguments.len());
            let mut root_ids = Vec::with_capacity(arguments.len());
            let mut i = 0usize;
            while i < arguments.len() {
                root_ids.push(arguments[i].expression);
                argument_names.push(resolve_optional_symbol(graph, arguments[i].name, origin)?);
                i += 1;
            }
            let args_fragment = if root_ids.is_empty() {
                None
            } else {
                match graph.extract_expression_fragment(root_ids.as_slice(), None, Vec::new()) {
                    Ok(fragment) => Some(Box::new(fragment)),
                    Err(_) => None,
                }
            };
            Ok(SourceLookupSyntax::TableFunction {
                name: build_symbol_list(graph, name.as_slice())?,
                arguments: args_fragment,
                argument_names,
                options: build_options(graph, options.as_slice())?,
                relation,
            })
        }
        SourceSyntax::DynamicTable { options, .. } => Ok(SourceLookupSyntax::DynamicTable {
            options: build_options(graph, options.as_slice())?,
            relation,
        }),
    }
}

fn build_snapshot_lookup_selector(
    graph: &PlanGraph,
    selector: &SnapshotSelector,
    origin: Origin,
) -> PlanResult<SnapshotLookupSelector> {
    match selector {
        SnapshotSelector::Latest => Ok(SnapshotLookupSelector::Latest),
        SnapshotSelector::Version(version) => Ok(SnapshotLookupSelector::Version(*version)),
        SnapshotSelector::TimestampMicroseconds(timestamp) => {
            Ok(SnapshotLookupSelector::TimestampMicroseconds(*timestamp))
        }
        SnapshotSelector::BranchOrTag(symbol) => Ok(SnapshotLookupSelector::BranchOrTag(
            graph.require_symbol_owned(*symbol, origin)?,
        )),
        SnapshotSelector::VersionExpression(expression) => {
            let fragment = graph.extract_expression_fragment(&[*expression], None, Vec::new())?;
            Ok(SnapshotLookupSelector::VersionExpression {
                expression: *expression,
                fragment,
            })
        }
        SnapshotSelector::TimestampExpression(expression) => {
            let fragment = graph.extract_expression_fragment(&[*expression], None, Vec::new())?;
            Ok(SnapshotLookupSelector::TimestampExpression {
                expression: *expression,
                fragment,
            })
        }
    }
}

fn build_source_request(
    graph: &PlanGraph,
    item: &PendingSourceItem,
) -> PlanResult<SourceLookupRequest> {
    match item {
        PendingSourceItem::Scan {
            relation,
            site,
            syntax,
            selector,
            use_temp_view_schema_stub,
        } => {
            let origin = relation_origin(graph, *relation);
            let syntax = build_source_lookup_syntax(graph, *relation, syntax, origin)?;
            let selector = build_snapshot_lookup_selector(graph, selector, origin)?;
            let metadata_references = collect_metadata_column_references(graph);
            Ok(SourceLookupRequest {
                site: *site,
                origin,
                syntax,
                selector,
                metadata_references,
                use_temp_view_schema_stub: *use_temp_view_schema_stub,
            })
        }
        PendingSourceItem::LocalRelation {
            relation,
            site,
            binding_id,
        } => {
            let origin = relation_origin(graph, *relation);
            Ok(SourceLookupRequest {
                site: *site,
                origin,
                syntax: SourceLookupSyntax::LocalRelation {
                    binding_id: graph.require_symbol_owned(*binding_id, origin)?,
                },
                selector: SnapshotLookupSelector::Latest,
                metadata_references: Vec::new(),
                use_temp_view_schema_stub: false,
            })
        }
        PendingSourceItem::Extension {
            relation,
            site,
            kind,
            payload_id,
        } => {
            let origin = relation_origin(graph, *relation);
            Ok(SourceLookupRequest {
                site: *site,
                origin,
                syntax: SourceLookupSyntax::Extension {
                    kind: graph.require_symbol_owned(*kind, origin)?,
                    relation: *relation,
                    payload_id: *payload_id,
                },
                selector: SnapshotLookupSelector::Latest,
                metadata_references: Vec::new(),
                use_temp_view_schema_stub: false,
            })
        }
        PendingSourceItem::Command { command, site } => {
            let origin = command_origin(graph, *command);
            let command_fragment = Box::new(graph.extract_command_subgraph(*command)?);
            Ok(SourceLookupRequest {
                site: *site,
                origin,
                syntax: SourceLookupSyntax::Command { command_fragment },
                selector: SnapshotLookupSelector::Latest,
                metadata_references: Vec::new(),
                use_temp_view_schema_stub: false,
            })
        }
    }
}

fn build_source_schema_descriptor(
    graph: &PlanGraph,
    schema: &Schema,
) -> PlanResult<SourceSchemaDescriptor> {
    let mut builder = CompactTableBuilder::new(graph.data_types().len(), graph.values().len());
    let fields = copy_schema_fields(&mut builder, graph, schema.fields.as_slice())?;
    let entries = copy_schema_metadata(&mut builder, graph, schema.metadata.entries.as_slice())?;
    let (symbols, data_types, _) = builder.into_parts();
    Ok(SourceSchemaDescriptor {
        symbols,
        data_types,
        schema: Schema {
            fields,
            metadata: Metadata { entries },
        },
    })
}

fn copy_schema_fields(
    builder: &mut CompactTableBuilder,
    graph: &PlanGraph,
    fields: &[sail_plan_core::graph::Field],
) -> PlanResult<Vec<sail_plan_core::graph::Field>> {
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
        out.push(builder.copy_field(graph.symbols(), graph.data_types(), field)?);
    }
    Ok(out)
}

fn copy_schema_metadata(
    builder: &mut CompactTableBuilder,
    graph: &PlanGraph,
    entries: &[MetadataEntry],
) -> PlanResult<Vec<MetadataEntry>> {
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        out.push(MetadataEntry {
            key: builder.copy_symbol(graph.symbols(), entry.key)?,
            value: builder.copy_symbol(graph.symbols(), entry.value)?,
        });
    }
    Ok(out)
}

fn starts_with_underscore(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        false
    } else {
        bytes[0] == b'_'
    }
}

fn collect_metadata_column_references(graph: &PlanGraph) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for expr in graph.expressions() {
        if let ExpressionKind::Column(ColumnReference::Unresolved(col)) = &expr.kind
            && let Some(parts) = extract_metadata_column_parts(graph, col)
        {
            out.push(parts);
        }
    }
    out
}

fn collect_qualifier_metadata_parts(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
    parts: &mut Vec<String>,
) -> Option<bool> {
    let mut has_underscore = false;
    for &q in qualifier {
        let s = graph.symbols().get(q)?;
        if starts_with_underscore(s) {
            has_underscore = true;
        }
        parts.push(String::from(s));
    }
    Some(has_underscore)
}

fn extract_metadata_column_parts(graph: &PlanGraph, col: &UnresolvedColumn) -> Option<Vec<String>> {
    let mut parts = Vec::with_capacity(col.qualifier.len() + 1);
    let qual_meta = collect_qualifier_metadata_parts(graph, col.qualifier.as_slice(), &mut parts)?;
    let name_str = graph.symbols().get(col.name)?;
    let name_meta = starts_with_underscore(name_str);
    let name = String::from(name_str);
    let is_meta = col.is_metadata_column || qual_meta || name_meta;
    if !is_meta {
        return None;
    }
    parts.push(name);
    Some(parts)
}

pub(crate) fn build_function_discovery_requests(
    graph: &PlanGraph,
    items: Vec<PendingFunctionDiscoveryItem>,
) -> PlanResult<Vec<(PendingFunctionDiscoveryItem, FunctionDiscoverLookupRequest)>> {
    let mut pairs = Vec::with_capacity(items.len());
    for item in items {
        let request = build_function_discovery_request(graph, &item)?;
        pairs.push((item, request));
    }
    Ok(pairs)
}

fn build_function_discovery_request(
    graph: &PlanGraph,
    item: &PendingFunctionDiscoveryItem,
) -> PlanResult<FunctionDiscoverLookupRequest> {
    Ok(FunctionDiscoverLookupRequest {
        site: item.site,
        expression: item.expression,
        origin: item.origin,
        name: build_symbol_list(graph, item.syntax.name.as_slice())?,
        inline_id: item.syntax.inline_id,
        inline_is_aggregate: item.syntax.inline_is_aggregate,
        is_user_defined: item.syntax.is_user_defined,
        is_internal: item.syntax.is_internal,
    })
}

fn build_prepared_arg_descriptors(
    arg_types: &[(sail_plan_core::graph::DataType, bool)],
    symbols: &mut SymbolTable,
    data_types: &mut Vec<sail_plan_core::graph::DataType>,
) -> PlanResult<Vec<FunctionBindArgumentDescriptor>> {
    let mut arguments = Vec::with_capacity(arg_types.len());
    let mut arg_i = 0usize;
    while arg_i < arg_types.len() {
        let arg_ty = arg_types[arg_i].0.clone();
        let nullable = arg_types[arg_i].1;
        let arg_name = symbols.intern("arg")?;
        let dt_id = DataTypeId(data_types.len() as u32);
        data_types.push(arg_ty);
        arguments.push(FunctionBindArgumentDescriptor {
            field: Field::new(arg_name, dt_id, nullable),
            alias: None,
            lambda_params: None,
            literal_value: None,
            constant_fragment: None,
        });
        arg_i += 1;
    }
    Ok(arguments)
}

fn build_prepared_subquery_request(
    site: SiteId,
    spec: PreparedSystemCallSpec,
) -> PlanResult<(PreparedSystemCallSpec, FunctionBindLookupRequest)> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let arguments = build_prepared_arg_descriptors(
        spec.argument_types.as_slice(),
        &mut symbols,
        &mut data_types,
    )?;
    let request = FunctionBindLookupRequest {
        site,
        expression: ExpressionId(0),
        origin: spec.origin,
        name: vec![spec.name.clone()],
        inline_id: None,
        discovered_target_handle: None,
        is_distinct: spec.is_distinct,
        is_user_defined: false,
        is_internal: Some(true),
        ignore_nulls: None,
        has_filter: false,
        has_order_by: false,
        is_window: spec.is_window,
        is_generator: spec.is_generator,
        symbols,
        data_types,
        values: ValueStore::new(),
        arguments,
        order_by_fields: Vec::new(),
    };
    Ok((spec, request))
}

pub(crate) fn build_prepared_subquery_requests(
    graph: &PlanGraph,
    specs: Vec<PreparedSystemCallSpec>,
) -> PlanResult<Vec<(PreparedSystemCallSpec, FunctionBindLookupRequest)>> {
    let base_site = graph.next_site_id();
    let mut requests = Vec::with_capacity(specs.len());
    let mut idx = 0u32;
    for spec in specs {
        let Some(site_raw) = base_site.checked_add(idx) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        let site = SiteId(site_raw);
        requests.push(build_prepared_subquery_request(site, spec)?);
        let Some(next_idx) = idx.checked_add(1) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        idx = next_idx;
    }
    Ok(requests)
}

pub(crate) fn build_function_requests_with_queue(
    graph: &PlanGraph,
    queue: &sail_plan_analyzer::analysis::FunctionBindingQueue,
    items: Vec<PendingFunctionItem>,
) -> PlanResult<Vec<(PendingFunctionItem, FunctionBindLookupRequest)>> {
    let mut requests = Vec::with_capacity(items.len());
    for item in items {
        let is_window = queue.is_window(item.expression);
        let is_generator = queue.is_generator(item.expression);
        let request = build_function_request(graph, &item, is_window, is_generator)?;
        requests.push((item, request));
    }
    Ok(requests)
}

fn extract_call_bind_tables(
    graph: &PlanGraph,
    expression: ExpressionId,
) -> PlanResult<(
    Origin,
    CompactTableBuilder,
    Vec<FunctionBindArgumentDescriptor>,
    Vec<sail_plan_core::graph::Field>,
)> {
    let Some(expr) = graph.expression(expression) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let origin = expr.origin;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return Err(PlanError::InvalidGraph { origin });
    };
    let mut tables = CompactTableBuilder::new(graph.data_types().len(), graph.values().len());
    let arguments =
        build_function_arg_descriptors(graph, &mut tables, call.arguments.as_slice(), origin)?;
    let order_by_fields =
        collect_order_by_fields(graph, &mut tables, call.order_by.as_slice(), origin)?;
    Ok((origin, tables, arguments, order_by_fields))
}

fn build_function_request(
    graph: &PlanGraph,
    item: &PendingFunctionItem,
    is_window: bool,
    is_generator: bool,
) -> PlanResult<FunctionBindLookupRequest> {
    let (origin, tables, arguments, order_by_fields) =
        extract_call_bind_tables(graph, item.expression)?;
    let (symbols, data_types, values) = tables.into_parts();
    let name = build_symbol_list(graph, item.syntax.name.as_slice())?;
    let is_distinct = item.is_distinct || item.syntax.is_distinct;
    let ignore_nulls = item.ignore_nulls.or(item.syntax.ignore_nulls);
    let has_filter = item.has_filter || item.syntax.filter.is_some();
    #[expect(clippy::unnecessary_first_then_check)]
    let has_order_by = item.has_order_by || item.syntax.order_by.first().is_some();
    let discovered_target_handle = match item.syntax.capabilities {
        Deferred::Ready(caps) => caps.target_handle,
        Deferred::Pending(_) => None,
    };
    Ok(FunctionBindLookupRequest {
        site: item.site,
        expression: item.expression,
        origin,
        name,
        inline_id: item.syntax.inline_id,
        discovered_target_handle,
        is_distinct,
        is_user_defined: item.syntax.is_user_defined,
        is_internal: item.syntax.is_internal,
        ignore_nulls,
        has_filter,
        has_order_by,
        is_window,
        is_generator,
        symbols,
        data_types,
        values,
        arguments,
        order_by_fields,
    })
}

fn build_function_arg_descriptors(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    args: &[sail_plan_core::graph::CallArgument],
    origin: Origin,
) -> PlanResult<Vec<FunctionBindArgumentDescriptor>> {
    let mut out = Vec::with_capacity(args.len());
    let mut i = 0usize;
    while i < args.len() {
        out.push(build_function_arg_descriptor(
            graph, tables, &args[i], origin,
        )?);
        i += 1;
    }
    Ok(out)
}

fn collect_order_by_fields(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    orders: &[sail_plan_core::graph::SortOrderExpr],
    origin: Origin,
) -> PlanResult<Vec<sail_plan_core::graph::Field>> {
    let mut out = Vec::with_capacity(orders.len());
    let mut i = 0usize;
    while i < orders.len() {
        let Some(sort_node) = graph.expression(orders[i].expression) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        let Deferred::Ready(f) = &sort_node.field else {
            return Err(PlanError::InvalidGraph {
                origin: sort_node.origin,
            });
        };
        out.push(tables.copy_field(graph.symbols(), graph.data_types(), f)?);
        i += 1;
    }
    Ok(out)
}

fn build_function_arg_value_parts(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    arg_expr: ExpressionId,
    arg_kind: &ExpressionKind,
) -> PlanResult<(Option<TypedValue>, Option<ExpressionFragment>)> {
    if let Some(tv) = arg_kind.as_literal() {
        let copied =
            tables.copy_typed_value(graph.symbols(), graph.data_types(), graph.values(), tv)?;
        Ok((Some(copied), None))
    } else if is_foldable_constant_candidate(graph, arg_expr) {
        let frag = graph
            .extract_expression_fragment(&[arg_expr], None, Vec::new())
            .ok();
        Ok((None, frag))
    } else {
        Ok((None, None))
    }
}

fn build_function_arg_descriptor(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    arg: &sail_plan_core::graph::CallArgument,
    origin: Origin,
) -> PlanResult<FunctionBindArgumentDescriptor> {
    let Some(arg_node) = graph.expression(arg.expression) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    let Deferred::Ready(field) = &arg_node.field else {
        return Err(PlanError::InvalidGraph {
            origin: arg_node.origin,
        });
    };
    let copied_field = tables.copy_field(graph.symbols(), graph.data_types(), field)?;
    let alias = resolve_optional_symbol(graph, arg.name, origin)?;
    let lambda_params = extract_lambda_param_names(graph, arg_node)?;
    let (literal_value, constant_fragment) =
        build_function_arg_value_parts(graph, tables, arg.expression, &arg_node.kind)?;
    Ok(FunctionBindArgumentDescriptor {
        field: copied_field,
        alias,
        lambda_params,
        literal_value,
        constant_fragment,
    })
}

fn extract_lambda_param_names(
    graph: &PlanGraph,
    arg_node: &sail_plan_core::graph::Expression,
) -> PlanResult<Option<Vec<String>>> {
    match &arg_node.kind {
        ExpressionKind::Lambda(lambda) => Ok(Some(collect_lambda_param_names(
            graph,
            lambda.parameters.as_slice(),
            arg_node.origin,
        )?)),
        _ => Ok(None),
    }
}

fn collect_lambda_param_names(
    graph: &PlanGraph,
    params: &[sail_plan_core::graph::LambdaParam],
    origin: Origin,
) -> PlanResult<Vec<String>> {
    let mut names = Vec::with_capacity(params.len());
    let mut i = 0usize;
    while i < params.len() {
        let text = match params[i].name.last() {
            Some(sym) => graph.require_symbol_owned(*sym, origin)?,
            None => String::from("_"),
        };
        names.push(text);
        i += 1;
    }
    Ok(names)
}

fn literal_bool_state(graph: &PlanGraph, id: ExpressionId) -> Option<Option<bool>> {
    let expr = graph.expression(id)?;
    let tv = expr.kind.as_literal()?;
    match tv.value {
        None => Some(None),
        Some(value_id) => match graph.value(value_id) {
            Some(sail_plan_core::graph::Value::Boolean(b)) => Some(Some(*b)),
            _ => None,
        },
    }
}

fn push_live_searched_case_children(
    graph: &PlanGraph,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expr: Option<ExpressionId>,
    stack: &mut Vec<ExpressionId>,
) {
    let mut always_matched = false;
    let mut i = 0usize;
    while i < when_then.len() && !always_matched {
        let (when_id, then_id) = when_then[i];
        stack.push(when_id);
        let (push_then, stop) = match literal_bool_state(graph, when_id) {
            Some(Some(true)) => (true, true),
            Some(Some(false)) | Some(None) => (false, false),
            None => (true, false),
        };
        if push_then {
            stack.push(then_id);
        }
        if stop {
            always_matched = true;
        }
        i += 1;
    }
    if !always_matched && let Some(else_id) = else_expr {
        stack.push(else_id);
    }
}

fn push_live_foldable_children(
    graph: &PlanGraph,
    expr: &sail_plan_core::graph::Expression,
    stack: &mut Vec<ExpressionId>,
) {
    match &expr.kind {
        ExpressionKind::Case(case) => {
            if case.operand.is_none() {
                push_live_searched_case_children(
                    graph,
                    case.when_then.as_slice(),
                    case.else_expr,
                    stack,
                );
            } else {
                expr.push_children(stack);
            }
        }
        ExpressionKind::Binary {
            operator: sail_plan_core::graph::BinaryOperator::And,
            left,
            right,
        } => {
            let left_id = *left;
            let right_id = *right;
            stack.push(left_id);
            let left_is_false = matches!(literal_bool_state(graph, left_id), Some(Some(false)));
            if !left_is_false {
                stack.push(right_id);
            }
        }
        ExpressionKind::Binary {
            operator: sail_plan_core::graph::BinaryOperator::Or,
            left,
            right,
        } => {
            let left_id = *left;
            let right_id = *right;
            stack.push(left_id);
            let left_is_true = matches!(literal_bool_state(graph, left_id), Some(Some(true)));
            if !left_is_true {
                stack.push(right_id);
            }
        }
        _ => expr.push_children(stack),
    }
}

fn is_foldable_constant_candidate(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() {
            return false;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        if !is_node_foldable_constant(graph, expr) {
            return false;
        }
        push_live_foldable_children(graph, expr, &mut stack);
    }
    true
}

fn is_node_foldable_constant(graph: &PlanGraph, expr: &sail_plan_core::graph::Expression) -> bool {
    match &expr.kind {
        ExpressionKind::Column(_)
        | ExpressionKind::OuterReference { .. }
        | ExpressionKind::Lambda(_)
        | ExpressionKind::LambdaVariable { .. }
        | ExpressionKind::Window(_)
        | ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. }
        | ExpressionKind::Wildcard { .. }
        | ExpressionKind::UnresolvedRegex { .. }
        | ExpressionKind::TableArgument { .. }
        | ExpressionKind::ArgumentSlot(_) => false,
        ExpressionKind::FunctionCall(call) => {
            let Deferred::Ready(function_id) = call.function else {
                return false;
            };
            let Some(def) = graph.resources().function(function_id) else {
                return false;
            };
            def.options.foldable
                && def.options.deterministic
                && matches!(
                    expr.properties,
                    Deferred::Ready(props) if props.constant && !props.volatile
                )
        }
        _ => !matches!(expr.properties, Deferred::Ready(props) if props.volatile),
    }
}

fn build_symbol_list(graph: &PlanGraph, symbols: &[SymbolId]) -> PlanResult<Vec<String>> {
    let mut list = Vec::with_capacity(symbols.len());
    for &symbol in symbols {
        list.push(graph.require_symbol_owned(symbol, Origin::none())?);
    }
    Ok(list)
}

fn build_options(
    graph: &PlanGraph,
    options: &[SourceOption],
) -> PlanResult<Vec<DecodedSourceOption>> {
    let mut built = Vec::with_capacity(options.len());
    for option in options {
        let key = graph.require_symbol_owned(option.key, Origin::none())?;
        let value = graph.require_symbol_owned(option.value, Origin::none())?;
        built.push(DecodedSourceOption { key, value });
    }
    Ok(built)
}

pub(crate) fn build_scan_read_requests(
    graph: &PlanGraph,
    candidates: Vec<ScanReadCandidate>,
) -> PlanResult<Vec<(ScanReadCandidate, ScanReadLookupRequest)>> {
    let mut pairs = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let request = build_scan_read_request(graph, &candidate)?;
        pairs.push((candidate, request));
    }
    Ok(pairs)
}

fn build_scan_read_request(
    graph: &PlanGraph,
    candidate: &ScanReadCandidate,
) -> PlanResult<ScanReadLookupRequest> {
    let Some(scan_relation) = graph.relation(candidate.scan_relation) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let origin = scan_relation.origin;
    let Deferred::Ready(scan_schema) = &scan_relation.schema else {
        return Err(PlanError::InvalidGraph { origin });
    };
    let source = graph.require_source(candidate.source_id, origin)?;
    let source_format = graph.require_symbol_owned(source.key.format, origin)?;
    let source_identifier = graph.require_symbol_owned(source.key.identifier, origin)?;
    let snapshot_version = snapshot_version(graph, candidate)?;
    verify_scan_site(graph, candidate)?;
    let (candidate_indices, filter_fragment) = if candidate.candidate_filters.is_empty() {
        (Vec::new(), None)
    } else {
        let mut indices = Vec::with_capacity(candidate.candidate_filters.len());
        for i in 0..candidate.candidate_filters.len() {
            indices.push(i as u32);
        }
        let fragment = graph.extract_expression_fragment(
            candidate.candidate_filters.as_slice(),
            Some(scan_schema.clone()),
            Vec::new(),
        )?;
        (indices, Some(fragment))
    };
    Ok(ScanReadLookupRequest {
        site: candidate.site,
        scan_relation: candidate.scan_relation,
        origin,
        source_format,
        source_identifier,
        snapshot_version,
        candidate_indices,
        filter_fragment,
    })
}

fn snapshot_version(
    graph: &PlanGraph,
    candidate: &ScanReadCandidate,
) -> PlanResult<Option<String>> {
    let Some(snapshot_id) = candidate.snapshot_id else {
        return Ok(None);
    };
    let Some(snapshot) = graph.resources().snapshot(candidate.source_id, snapshot_id) else {
        return Err(PlanError::UnresolvedSnapshot {
            origin: Origin::none(),
        });
    };
    let version = graph.require_symbol_owned(snapshot.key.version, Origin::none())?;
    Ok(Some(version))
}

pub(crate) struct PendingCommandAnalysisItem {
    pub(crate) command: CommandId,
    pub(crate) site: SiteId,
    pub(crate) origin: Origin,
    pub(crate) round: u8,
}

pub(crate) fn collect_pending_command_analyses(
    graph: &PlanGraph,
) -> Vec<PendingCommandAnalysisItem> {
    let reachable = graph.reachable_commands();
    let mut items = Vec::new();
    let mut i = 0usize;
    while i < graph.commands().len() {
        if i < reachable.len() && reachable[i] {
            let cmd = &graph.commands()[i];
            if cmd.needs_command_analysis()
                && let Some(site) = cmd.site()
            {
                items.push(PendingCommandAnalysisItem {
                    command: CommandId(i as u32),
                    site,
                    origin: cmd.origin,
                    round: cmd.analysis_round,
                });
            }
        }
        i += 1;
    }
    items
}

pub(crate) fn build_command_analysis_requests(
    graph: &PlanGraph,
    items: Vec<PendingCommandAnalysisItem>,
) -> PlanResult<
    Vec<(
        PendingCommandAnalysisItem,
        crate::runtime::CommandAnalysisRequest,
    )>,
> {
    let mut pairs = Vec::with_capacity(items.len());
    for item in items {
        let command_fragment = Box::new(graph.extract_command_subgraph(item.command)?);
        let request = crate::runtime::CommandAnalysisRequest {
            site: item.site,
            command: item.command,
            origin: item.origin,
            round: item.round,
            command_fragment,
        };
        pairs.push((item, request));
    }
    Ok(pairs)
}

pub(crate) struct PendingCommandPrepareItem {
    pub(crate) command: CommandId,
    pub(crate) site: SiteId,
    pub(crate) origin: Origin,
}

fn is_explain_root(graph: &PlanGraph) -> bool {
    match graph.root() {
        PlanRoot::Command(cmd_id) => match graph.command(cmd_id) {
            Some(cmd) => matches!(cmd.kind, CommandKind::Explain(_)),
            None => false,
        },
        PlanRoot::Relation(_) => false,
    }
}

pub(crate) fn collect_pending_command_preparations(
    graph: &PlanGraph,
) -> Vec<PendingCommandPrepareItem> {
    let reachable = graph.reachable_commands();
    let mut items = Vec::new();
    let mut i = 0usize;
    while i < graph.commands().len() {
        if i < reachable.len() && reachable[i] {
            let cmd = &graph.commands()[i];
            if !cmd.skipped
                && let Some(site) = cmd.site()
            {
                items.push(PendingCommandPrepareItem {
                    command: CommandId(i as u32),
                    site,
                    origin: cmd.origin,
                });
            }
        }
        i += 1;
    }
    items
}

pub(crate) fn build_command_prepare_requests(
    graph: &PlanGraph,
    items: Vec<PendingCommandPrepareItem>,
) -> PlanResult<Vec<(PendingCommandPrepareItem, CommandPrepareRequest)>> {
    let for_explain = is_explain_root(graph);
    let mut pairs = Vec::with_capacity(items.len());
    for item in items {
        let command_fragment = Box::new(graph.extract_command_subgraph(item.command)?);
        let request = CommandPrepareRequest {
            site: item.site,
            command: item.command,
            origin: item.origin,
            for_explain,
            command_fragment,
        };
        pairs.push((item, request));
    }
    Ok(pairs)
}

fn verify_scan_site(graph: &PlanGraph, candidate: &ScanReadCandidate) -> PlanResult<()> {
    let Some(relation) = graph.relation(candidate.scan_relation) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    match &relation.kind {
        RelationKind::Scan(scan) if scan.site == candidate.site => match scan.source {
            Deferred::Ready(source_id) if source_id == candidate.source_id => Ok(()),
            _ => Err(PlanError::InvalidGraph {
                origin: relation.origin,
            }),
        },
        _ => Err(PlanError::InvalidGraph {
            origin: relation.origin,
        }),
    }
}
