// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    FunctionBindingQueue, PendingFunctionDiscoveryItem, PendingFunctionItem, PendingPivotItem,
    PendingSourceItem,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, CompactTableBuilder, DataType, DataTypeId, Deferred, Expression,
    ExpressionFragment, ExpressionId, ExpressionKind, Field, LambdaParameter, Metadata,
    MetadataEntry, Origin, PlanGraph, RelationId, Schema, SiteId, SnapshotSelector,
    SortOrderExpression, SourceSyntax, SymbolId, SymbolTable, TypedValue, Value, ValueStore,
};
use sail_plan_optimizer::logical::PreparedSystemCallSpec;
use sail_plan_optimizer::physical::ScanReadCandidate;

use crate::runtime::{
    CommandAnalysisRequest, CommandPrepareRequest, FunctionBindArgumentDescriptor,
    FunctionBindLookupRequest, FunctionDiscoverLookupRequest, PivotLookupRequest,
    ScanReadLookupRequest, SnapshotLookupSelector, SourceLookupRequest, SourceLookupSyntax,
    SourceSchemaDescriptor,
};
use crate::schedule::steps::checks::{
    PendingCommandAnalysisItem, PendingCommandPrepareItem, is_explain_root,
    is_foldable_constant_candidate, verify_scan_site,
};
use crate::schedule::steps::metadata::{
    build_options, build_source_schema_descriptor, build_symbol_list,
    collect_metadata_column_references, command_origin, relation_origin, resolve_optional_symbol,
};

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
        let request = PivotLookupRequest {
            site: item.site,
            relation: item.relation,
            origin: item.origin,
            pivot_fragment: Box::new(pivot_fragment),
        };
        requests.push((item, request));
        i += 1;
    }
    Ok(requests)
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

pub(crate) fn build_prepared_subquery_requests(
    graph: &PlanGraph,
    specs: Vec<PreparedSystemCallSpec>,
) -> PlanResult<Vec<(PreparedSystemCallSpec, FunctionBindLookupRequest)>> {
    let base_site = graph.next_site_id();
    let mut requests = Vec::with_capacity(specs.len());
    let mut index = 0u32;
    for spec in specs {
        let Some(site_raw) = base_site.checked_add(index) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        let site = SiteId(site_raw);
        requests.push(build_prepared_subquery_request(site, spec)?);
        let Some(next_index) = index.checked_add(1) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        index = next_index;
    }
    Ok(requests)
}

pub(crate) fn build_function_requests_with_queue(
    graph: &PlanGraph,
    queue: &FunctionBindingQueue,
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

pub(crate) fn build_command_analysis_requests(
    graph: &PlanGraph,
    items: Vec<PendingCommandAnalysisItem>,
) -> PlanResult<Vec<(PendingCommandAnalysisItem, CommandAnalysisRequest)>> {
    let mut pairs = Vec::with_capacity(items.len());
    for item in items {
        let command_fragment = Box::new(graph.extract_command_subgraph(item.command)?);
        let request = CommandAnalysisRequest {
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
            let (argument_names, arguments_fragment, table_arguments) =
                extract_table_function_arguments(graph, arguments.as_slice(), origin)?;
            Ok(SourceLookupSyntax::TableFunction {
                name: build_symbol_list(graph, name.as_slice())?,
                arguments: arguments_fragment,
                argument_names,
                table_arguments,
                options: build_options(graph, options.as_slice())?,
                relation,
            })
        }
        SourceSyntax::DynamicTable {
            name_expression,
            options,
        } => {
            let name_fragment =
                match graph.extract_expression_fragment(&[*name_expression], None, Vec::new()) {
                    Ok(fragment) => Some(Box::new(fragment)),
                    Err(_) => None,
                };
            Ok(SourceLookupSyntax::DynamicTable {
                name_expression: name_fragment,
                options: build_options(graph, options.as_slice())?,
                relation,
            })
        }
    }
}

fn extract_table_function_arg_names(
    graph: &PlanGraph,
    arguments: &[CallArgument],
    origin: Origin,
) -> PlanResult<Vec<Option<String>>> {
    let mut argument_names = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        argument_names.push(resolve_optional_symbol(graph, arguments[i].name, origin)?);
        i += 1;
    }
    Ok(argument_names)
}

fn extract_table_function_table_args(
    graph: &PlanGraph,
    arguments: &[CallArgument],
) -> PlanResult<Vec<Option<Box<PlanGraph>>>> {
    let mut table_arguments = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let mut table_relation = None;
        if let Some(expression) = graph.expression(arguments[i].expression)
            && let ExpressionKind::TableArgument { relation } = &expression.kind
        {
            table_relation = Some(*relation);
        }
        match table_relation {
            Some(relation_id) => {
                let subgraph = graph.extract_relation_subgraph(relation_id)?;
                table_arguments.push(Some(Box::new(subgraph)));
            }
            None => {
                table_arguments.push(None);
            }
        }
        i += 1;
    }
    Ok(table_arguments)
}

fn collect_table_function_scalar_roots(
    graph: &PlanGraph,
    arguments: &[CallArgument],
) -> Vec<ExpressionId> {
    let mut root_ids = Vec::new();
    let mut i = 0usize;
    while i < arguments.len() {
        let mut is_table = false;
        if let Some(expression) = graph.expression(arguments[i].expression)
            && matches!(expression.kind, ExpressionKind::TableArgument { .. })
        {
            is_table = true;
        }
        if !is_table {
            root_ids.push(arguments[i].expression);
        }
        i += 1;
    }
    root_ids
}

#[expect(clippy::type_complexity)]
fn extract_table_function_arguments(
    graph: &PlanGraph,
    arguments: &[CallArgument],
    origin: Origin,
) -> PlanResult<(
    Vec<Option<String>>,
    Option<Box<ExpressionFragment>>,
    Vec<Option<Box<PlanGraph>>>,
)> {
    let argument_names = extract_table_function_arg_names(graph, arguments, origin)?;
    let table_arguments = extract_table_function_table_args(graph, arguments)?;
    let root_ids = collect_table_function_scalar_roots(graph, arguments);
    let arguments_fragment = if root_ids.is_empty() {
        None
    } else {
        match graph.extract_expression_fragment(root_ids.as_slice(), None, Vec::new()) {
            Ok(fragment) => Some(Box::new(fragment)),
            Err(_) => None,
        }
    };
    Ok((argument_names, arguments_fragment, table_arguments))
}

fn build_optional_source_schema_descriptor(
    graph: &PlanGraph,
    schema: &Option<Schema>,
) -> PlanResult<Option<SourceSchemaDescriptor>> {
    match schema {
        Some(schema) => Ok(Some(build_source_schema_descriptor(graph, schema)?)),
        None => Ok(None),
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
            match graph.extract_expression_fragment(&[*expression], None, Vec::new()) {
                Ok(fragment) => Ok(SnapshotLookupSelector::VersionExpression {
                    expression: *expression,
                    fragment,
                }),
                Err(PlanError::InvalidFragment { .. }) => {
                    let eval_graph = graph.extract_expression_eval_graph(*expression, origin)?;
                    Ok(SnapshotLookupSelector::VersionGraph {
                        expression: *expression,
                        graph: Box::new(eval_graph),
                    })
                }
                Err(err) => Err(err),
            }
        }
        SnapshotSelector::TimestampExpression(expression) => {
            match graph.extract_expression_fragment(&[*expression], None, Vec::new()) {
                Ok(fragment) => Ok(SnapshotLookupSelector::TimestampExpression {
                    expression: *expression,
                    fragment,
                }),
                Err(PlanError::InvalidFragment { .. }) => {
                    let eval_graph = graph.extract_expression_eval_graph(*expression, origin)?;
                    Ok(SnapshotLookupSelector::TimestampGraph {
                        expression: *expression,
                        graph: Box::new(eval_graph),
                    })
                }
                Err(err) => Err(err),
            }
        }
    }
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

fn build_prepared_subquery_request(
    site: SiteId,
    spec: PreparedSystemCallSpec,
) -> PlanResult<(PreparedSystemCallSpec, FunctionBindLookupRequest)> {
    let mut symbols = SymbolTable::new();
    let (arguments, data_types) =
        build_prepared_arg_descriptors(spec.argument_types.as_slice(), &mut symbols)?;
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

fn build_prepared_arg_descriptors(
    argument_types: &[(DataType, bool)],
    symbols: &mut SymbolTable,
) -> PlanResult<(Vec<FunctionBindArgumentDescriptor>, Vec<DataType>)> {
    let mut arguments = Vec::with_capacity(argument_types.len());
    let mut data_types = Vec::with_capacity(argument_types.len());
    let mut index = 0usize;
    while index < argument_types.len() {
        let argument_type = argument_types[index].0.clone();
        let nullable = argument_types[index].1;
        let argument_name = symbols.intern("arg")?;
        let data_type_id = DataTypeId(data_types.len() as u32);
        data_types.push(argument_type);
        arguments.push(FunctionBindArgumentDescriptor {
            field: Field::new(argument_name, data_type_id, nullable),
            alias: None,
            is_column: true,
            lambda_parameters: None,
            literal_value: None,
            constant_fragment: None,
        });
        index += 1;
    }
    Ok((arguments, data_types))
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
        Deferred::Ready(capabilities) => capabilities.target_handle,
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

fn extract_call_bind_tables(
    graph: &PlanGraph,
    expression: ExpressionId,
) -> PlanResult<(
    Origin,
    CompactTableBuilder,
    Vec<FunctionBindArgumentDescriptor>,
    Vec<Field>,
)> {
    let Some(expression_node) = graph.expression(expression) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let origin = expression_node.origin;
    let ExpressionKind::FunctionCall(call) = &expression_node.kind else {
        return Err(PlanError::InvalidGraph { origin });
    };
    let mut tables = CompactTableBuilder::new(graph.data_types().len(), graph.values().len());
    let arguments = build_function_arg_descriptors(
        graph,
        &mut tables,
        call.arguments.as_slice(),
        call.argument_metadata.as_slice(),
        origin,
    )?;
    let order_by_fields =
        collect_order_by_fields(graph, &mut tables, call.order_by.as_slice(), origin)?;
    Ok((origin, tables, arguments, order_by_fields))
}

fn build_function_arg_descriptors(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    arguments: &[CallArgument],
    argument_metadata: &[Option<Metadata>],
    origin: Origin,
) -> PlanResult<Vec<FunctionBindArgumentDescriptor>> {
    let mut out = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let extra_metadata = if i < argument_metadata.len() {
            argument_metadata[i].as_ref()
        } else {
            None
        };
        out.push(build_function_arg_descriptor(
            graph,
            tables,
            &arguments[i],
            extra_metadata,
            origin,
        )?);
        i += 1;
    }
    Ok(out)
}

fn copy_extra_metadata(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    metadata: &Metadata,
) -> PlanResult<Metadata> {
    let mut entries = Vec::with_capacity(metadata.entries.len());
    let mut i = 0usize;
    while i < metadata.entries.len() {
        let key = tables.copy_symbol(graph.symbols(), metadata.entries[i].key)?;
        let value = tables.copy_symbol(graph.symbols(), metadata.entries[i].value)?;
        entries.push(MetadataEntry { key, value });
        i += 1;
    }
    Ok(Metadata { entries })
}

fn extract_struct_field_symbol(
    graph: &PlanGraph,
    child: ExpressionId,
    extraction: ExpressionId,
) -> Option<SymbolId> {
    let child_data_type = graph.expression_field(child)?.data_type;
    let Some(DataType::Struct { .. }) = graph.data_type(child_data_type) else {
        return None;
    };
    let extraction_expression = graph.expression(extraction)?;
    let ExpressionKind::Literal(typed_value) = &extraction_expression.kind else {
        return None;
    };
    let value_id = typed_value.value?;
    match graph.value(value_id) {
        Some(Value::Utf8(symbol)) => Some(*symbol),
        _ => None,
    }
}

fn classify_function_arg_column(
    graph: &PlanGraph,
    expression_id: ExpressionId,
) -> (bool, Option<SymbolId>) {
    let Some(argument_node) = graph.expression(expression_id) else {
        return (false, None);
    };
    match &argument_node.kind {
        ExpressionKind::Column(_) | ExpressionKind::LambdaVariable { .. } => (true, None),
        ExpressionKind::GetStructField(get) => (true, Some(get.field_name)),
        ExpressionKind::ExtractValue { child, extraction } => {
            let extracted_symbol = extract_struct_field_symbol(graph, *child, *extraction);
            (extracted_symbol.is_some(), extracted_symbol)
        }
        _ => (false, None),
    }
}

fn build_function_arg_descriptor(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    argument: &CallArgument,
    extra_metadata: Option<&Metadata>,
    origin: Origin,
) -> PlanResult<FunctionBindArgumentDescriptor> {
    let Some(argument_node) = graph.expression(argument.expression) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    let Deferred::Ready(field) = &argument_node.field else {
        return Err(PlanError::InvalidGraph {
            origin: argument_node.origin,
        });
    };
    let mut copied_field = tables.copy_field(graph.symbols(), graph.data_types(), field)?;
    if let Some(metadata) = extra_metadata {
        copied_field.metadata = copy_extra_metadata(graph, tables, metadata)?;
    }
    let alias = resolve_optional_symbol(graph, argument.name, origin)?;
    let (is_column, extracted_name) = classify_function_arg_column(graph, argument.expression);
    if alias.is_none()
        && let Some(symbol) = extracted_name
    {
        copied_field.name = tables.copy_symbol(graph.symbols(), symbol)?;
    }
    let lambda_parameters = extract_lambda_param_names(graph, argument_node)?;
    let (literal_value, constant_fragment) =
        build_function_arg_value_parts(graph, tables, argument.expression, &argument_node.kind)?;
    Ok(FunctionBindArgumentDescriptor {
        field: copied_field,
        alias,
        is_column,
        lambda_parameters,
        literal_value,
        constant_fragment,
    })
}

fn build_function_arg_value_parts(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    argument_expression: ExpressionId,
    argument_kind: &ExpressionKind,
) -> PlanResult<(Option<TypedValue>, Option<ExpressionFragment>)> {
    if let Some(literal) = argument_kind.as_literal() {
        let copied = tables.copy_typed_value(
            graph.symbols(),
            graph.data_types(),
            graph.values(),
            literal,
        )?;
        Ok((Some(copied), None))
    } else if is_foldable_constant_candidate(graph, argument_expression) {
        let fragment = graph
            .extract_expression_fragment(&[argument_expression], None, Vec::new())
            .ok();
        Ok((None, fragment))
    } else {
        Ok((None, None))
    }
}

fn extract_lambda_param_names(
    graph: &PlanGraph,
    argument_node: &Expression,
) -> PlanResult<Option<Vec<String>>> {
    match &argument_node.kind {
        ExpressionKind::Lambda(lambda) => Ok(Some(collect_lambda_param_names(
            graph,
            lambda.parameters.as_slice(),
            argument_node.origin,
        )?)),
        _ => Ok(None),
    }
}

fn collect_lambda_param_names(
    graph: &PlanGraph,
    parameters: &[LambdaParameter],
    origin: Origin,
) -> PlanResult<Vec<String>> {
    let mut names = Vec::with_capacity(parameters.len());
    let mut i = 0usize;
    while i < parameters.len() {
        let text = match parameters[i].name.last() {
            Some(symbol) => graph.require_symbol_owned(*symbol, origin)?,
            None => String::from("_"),
        };
        names.push(text);
        i += 1;
    }
    Ok(names)
}

fn collect_order_by_fields(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    orders: &[SortOrderExpression],
    origin: Origin,
) -> PlanResult<Vec<Field>> {
    let mut out = Vec::with_capacity(orders.len());
    let mut i = 0usize;
    while i < orders.len() {
        let Some(sort_node) = graph.expression(orders[i].expression) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        let Deferred::Ready(field) = &sort_node.field else {
            return Err(PlanError::InvalidGraph {
                origin: sort_node.origin,
            });
        };
        out.push(tables.copy_field(graph.symbols(), graph.data_types(), field)?);
        i += 1;
    }
    Ok(out)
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
