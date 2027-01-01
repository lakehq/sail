// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::DataType;
use arrow_schema::Schema;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::{
    LakeProcedureDataType, LakeProcedureInvocation, LakeProcedureTarget, LakeProcedureValue,
};
use sail_common_datafusion::lakerelation::LakeRelationWrite;
use sail_plan_analyzer::analysis::{
    ExternalCommandAnalysis, ExternalDynamicExpression, ExternalSchemaBinding,
};
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    ColumnReference, CommandId, Deferred, DynamicExpressionRole, ExpressionFragment,
    ExpressionKind, ExpressionScope, ExpressionUseContext, Origin, PlanGraph, Relation,
    RelationKind, Scan, SnapshotSelector, SourceSyntax,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, parse_multipart_identifier};
use crate::services::command::procedure::argument::{
    BoundProcedureArg, bind_procedure_arguments, evaluate_literal_string_argument,
    evaluate_procedure_argument, expression_arrow_data_type,
};
use crate::services::command::procedure::invocation::{
    procedure_path_source, resolve_procedure_table_planning, table_name_for_display,
    validate_and_qualify_catalog_procedure_tables,
};
use crate::services::command::procedure::{ResolvedLakeProcedure, is_procedure_path};
use crate::services::command::write::{is_expression_volatile, lake_write_capabilities};

pub(crate) async fn analyze_lake_procedure(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    round: u8,
    resolved: ResolvedLakeProcedure,
    arguments: Vec<BoundProcedureArg>,
    named_arguments: Vec<(String, BoundProcedureArg)>,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    if round > 0 {
        // Validate determinism on already-analyzed dynamic predicate expressions.
        if let Some(cmd) = graph.command(command_id) {
            for dyn_expr in &cmd.dynamic_expressions {
                if matches!(dyn_expr.role, DynamicExpressionRole::OptionPredicate)
                    && is_expression_volatile(graph, dyn_expr.expression)
                {
                    return Err(PlanServiceError::InvalidInput(
                        "Procedure predicates must be deterministic".to_string(),
                    ));
                }
            }
        }
        return Ok(ExternalCommandAnalysis::done());
    }

    let ResolvedLakeProcedure {
        catalog: procedure_catalog,
        namespace: _,
        lake_source: lake_source_name,
        provider,
        procedure,
    } = resolved;
    let context = op.context.clone();
    let config = op.config.clone();
    let manager = context.extension::<CatalogManager>()?;
    let registry = context.extension::<DataSourceRegistry>()?;
    procedure.validate()?;

    let bound = bind_procedure_arguments(&procedure, arguments, named_arguments)?;
    let lake_caps = lake_write_capabilities(&context, &lake_source_name);
    let mut values = Vec::with_capacity(bound.len());
    for (parameter, argument) in procedure.parameters.iter().zip(bound) {
        values.push(match argument {
            Some(BoundProcedureArg::LiteralString(text)) => {
                evaluate_literal_string_argument(text, parameter.data_type)?
            }
            Some(BoundProcedureArg::Expr(expr_id)) => {
                let source = expression_arrow_data_type(graph, expr_id)?;
                if lake_caps.in_place_table_replace
                    && procedure.name == "restore"
                    && parameter.data_type == LakeProcedureDataType::TimestampMicros
                    && !matches!(
                        source,
                        DataType::Utf8
                            | DataType::LargeUtf8
                            | DataType::Utf8View
                            | DataType::Timestamp(..)
                            | DataType::Date32
                            | DataType::Date64
                    )
                {
                    return Err(PlanServiceError::InvalidInput(
                        "RESTORE TIMESTAMP AS OF requires a string or timestamp expression"
                            .to_string(),
                    ));
                }
                evaluate_procedure_argument(op, graph, expr_id, &source, parameter.data_type)?
            }
            None => LakeProcedureValue::Null,
        });
    }
    let needs_relation_or_predicate = procedure.parameters.iter().any(|p| {
        matches!(
            p.data_type,
            LakeProcedureDataType::RelationName | LakeProcedureDataType::SqlPredicate
        )
    });
    let mut invocation = LakeProcedureInvocation {
        arguments: values,
        procedure,
    };
    let needs_sql_predicate = invocation.procedure.parameters.iter().any(|p| {
        p.data_type == LakeProcedureDataType::SqlPredicate
            && matches!(
                invocation.argument(&p.name),
                Some(LakeProcedureValue::Utf8(_))
            )
    });

    if lake_caps.staged_table_replace
        && matches!(
            invocation.procedure.name.as_str(),
            "migrate" | "snapshot" | "register_table" | "register_view" | "unregister_table"
        )
    {
        let _ = validate_and_qualify_catalog_procedure_tables(
            &manager,
            &procedure_catalog,
            &mut invocation,
        )?;
    }

    let mut cached_table_info: Option<SourceInfo> = None;
    if let LakeProcedureTarget::Table {
        parameter: target_param,
    }
    | LakeProcedureTarget::TableOrPath {
        parameter: target_param,
    } = &invocation.procedure.target
    {
        let Some(LakeProcedureValue::Utf8(raw_target)) = invocation.argument(target_param) else {
            return Err(PlanServiceError::InvalidInput(format!(
                "Procedure target argument '{target_param}' must be a non-null string"
            )));
        };
        let allow_path = matches!(
            invocation.procedure.target,
            LakeProcedureTarget::TableOrPath { .. }
        );
        let path_target = if allow_path && is_procedure_path(raw_target) {
            Some(raw_target.clone())
        } else {
            let table_reference = parse_multipart_identifier(raw_target)?;
            if allow_path
                && let [format, path] = table_reference.as_slice()
                && format.eq_ignore_ascii_case(&lake_source_name)
                && is_procedure_path(path)
            {
                Some(path.clone())
            } else if allow_path {
                manager
                    .delta_table_path(&table_reference)
                    .await?
                    .map(str::to_string)
            } else {
                None
            }
        };
        if let Some(path) = path_target {
            let mut info = procedure_path_source(path, config.case_sensitive);
            if !config.lakehouse_options.is_empty() {
                info.options.push(OptionLayer::OptionList {
                    items: config.lakehouse_options.clone(),
                });
            }
            cached_table_info = Some(info);
        } else {
            let table_reference = parse_multipart_identifier(raw_target)?;
            let validate_procedure_catalog = |catalog: &str| {
                if !catalog.eq_ignore_ascii_case(&procedure_catalog) {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Cannot run procedure from catalog '{procedure_catalog}' against table '{}' in catalog '{catalog}'",
                        table_reference.join("."),
                    )));
                }
                Ok(())
            };
            let full_lookup = match manager
                .resolve_table_reference_with_default_catalog(&procedure_catalog, &table_reference)
            {
                Ok(resolved_table) => {
                    validate_procedure_catalog(resolved_table.catalog())?;
                    manager
                        .get_table_by_reference(&resolved_table)
                        .await
                        .map(|status| (resolved_table, status))
                }
                Err(error) => Err(error),
            };
            let (resolved_table, table_status, relation_opts) = match full_lookup {
                Ok((resolved_table, status)) => (resolved_table, status, None),
                Err(
                    error @ (CatalogError::NotFound(_, _)
                    | CatalogError::NotSupported(_)
                    | CatalogError::InvalidNamespace(_)
                    | CatalogError::InvalidArgument(_)),
                ) => {
                    let [base @ .., suffix] = table_reference.as_slice() else {
                        return Err(error.into());
                    };
                    let Some(relation_write) =
                        provider.table_relation_write(&invocation.procedure.name, suffix)
                    else {
                        return Err(error.into());
                    };
                    if base.is_empty() {
                        return Err(error.into());
                    }
                    let base_table = match manager
                        .resolve_table_reference_with_default_catalog(&procedure_catalog, base)
                    {
                        Ok(base_table) => base_table,
                        Err(
                            CatalogError::NotFound(_, _)
                            | CatalogError::NotSupported(_)
                            | CatalogError::InvalidNamespace(_)
                            | CatalogError::InvalidArgument(_),
                        ) => return Err(error.into()),
                        Err(base_error) => return Err(base_error.into()),
                    };
                    validate_procedure_catalog(base_table.catalog())?;
                    match relation_write {
                        LakeRelationWrite::Options(items) => {
                            let status = manager.get_table_by_reference(&base_table).await?;
                            (base_table, status, Some(items))
                        }
                        LakeRelationWrite::Disallowed { reason } => {
                            let status = match manager.get_table_by_reference(&base_table).await {
                                Ok(status) => status,
                                Err(
                                    CatalogError::NotFound(_, _)
                                    | CatalogError::NotSupported(_)
                                    | CatalogError::InvalidNamespace(_)
                                    | CatalogError::InvalidArgument(_),
                                ) => return Err(error.into()),
                                Err(base_error) => return Err(base_error.into()),
                            };
                            if matches!(
                                &status.kind,
                                TableKind::Table { format, .. }
                                    if format.eq_ignore_ascii_case(&lake_source_name)
                            ) {
                                return Err(PlanServiceError::InvalidInput(reason));
                            }
                            return Err(error.into());
                        }
                    }
                }
                Err(error) => return Err(error.into()),
            };
            let TableKind::Table {
                location,
                format,
                properties,
                ..
            } = &table_status.kind
            else {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Lakehouse procedure target is not a table: {}",
                    table_name_for_display(&table_status)
                )));
            };
            if !format.eq_ignore_ascii_case(&lake_source_name) {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Procedure '{}' is provided by lake source '{lake_source_name}' and cannot target table '{}' with format '{format}'",
                    invocation.procedure.name,
                    table_name_for_display(&table_status)
                )));
            }
            if needs_sql_predicate && let Some(loc) = location.clone() {
                let mut canonical_table = vec![resolved_table.catalog().to_string()];
                canonical_table.extend(table_status.database.iter().cloned());
                canonical_table.push(table_status.name.clone());
                let planning = resolve_procedure_table_planning(
                    &context,
                    manager.as_ref(),
                    &canonical_table,
                    format,
                    invocation.procedure.access,
                )
                .await?;
                let mut info = SourceInfo {
                    paths: vec![loc],
                    lakehouse_table: Some(planning.access),
                    schema: None,
                    constraints: Default::default(),
                    partition_by: Vec::new(),
                    bucket_by: None,
                    sort_order: Vec::new(),
                    options: vec![OptionLayer::TablePropertyList {
                        items: properties.clone(),
                    }],
                    read_case_sensitive: config.case_sensitive,
                    snapshot_pins: None,
                };
                if !config.lakehouse_options.is_empty() {
                    info.options.push(OptionLayer::OptionList {
                        items: config.lakehouse_options.clone(),
                    });
                }
                if let Some(items) = relation_opts {
                    info.options.push(OptionLayer::OptionList { items });
                }
                cached_table_info = Some(info);
            }
        }
    }

    if !needs_relation_or_predicate {
        return Ok(ExternalCommandAnalysis::done());
    }

    let mut out = ExternalCommandAnalysis::done();
    let mut saw_input_rel = false;
    let mut schema_bindings: Vec<ExternalSchemaBinding> = Vec::new();

    for parameter in &invocation.procedure.parameters {
        if parameter.data_type == LakeProcedureDataType::RelationName {
            if let Some(LakeProcedureValue::Utf8(name)) = invocation.argument(&parameter.name) {
                if saw_input_rel {
                    return Err(PlanServiceError::InvalidInput(
                        "A procedure can have only one relational input".to_string(),
                    ));
                }
                saw_input_rel = true;
                let parts = parse_multipart_identifier(name)?;
                let mut scan_graph =
                    PlanGraph::from_empty(op.plan_context(), false, Origin::none());
                let site = scan_graph
                    .allocate_site_id()
                    .map_err(PlanBackendError::from)?;
                let name_syms = parts
                    .iter()
                    .map(|p| scan_graph.intern_symbol(p))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(PlanBackendError::from)?;
                let relation_id = scan_graph
                    .add_relation_detached(Relation::new(
                        RelationKind::Scan(Scan {
                            site,
                            source: Deferred::Pending(SourceSyntax::NamedTable {
                                name: name_syms,
                                options: Vec::new(),
                            }),
                            snapshot: Deferred::Pending(SnapshotSelector::Latest),
                            read: Deferred::pending(),
                        }),
                        Origin::none(),
                    ))
                    .map_err(PlanBackendError::from)?;
                scan_graph
                    .set_relation_root(relation_id)
                    .map_err(PlanBackendError::from)?;
                out.extra_executable_inputs.push(scan_graph);
                out.needs_reanalysis = true;
            }
            continue;
        }
        if parameter.data_type != LakeProcedureDataType::SqlPredicate {
            continue;
        }
        let Some(LakeProcedureValue::Utf8(sql)) = invocation.argument(&parameter.name) else {
            continue;
        };
        let Some(info) = cached_table_info.as_ref() else {
            continue;
        };
        let metadata = registry
            .get_lake_source(&lake_source_name)?
            .infer_metadata(&context.state(), info.clone())
            .await?;
        let binding_idx = schema_bindings.len() as u32;
        let portable_schema = schema_from_arrow(
            &mut out.symbols,
            &mut out.data_types,
            metadata.schema.as_ref(),
        )?;
        schema_bindings.push(ExternalSchemaBinding {
            schema: portable_schema,
            qualifier: None,
            plan_id: None,
        });
        let frontend = op.require_sql_frontend_arc()?;
        let fragment =
            frontend.translate_sql_expr(sql, op.plan_context(), &mut op.catalog_state)?;
        validate_procedure_predicate_columns(
            &fragment,
            metadata.schema.as_ref(),
            config.case_sensitive,
        )?;
        let label_sym = out
            .symbols
            .intern(&parameter.name)
            .map_err(PlanBackendError::from)?;
        out.dynamic_expressions.push(ExternalDynamicExpression {
            fragment,
            root_index: 0,
            role: DynamicExpressionRole::OptionPredicate,
            label: Some(label_sym),
            scope: ExpressionScope::schema(binding_idx, None),
            context: ExpressionUseContext::predicate(),
        });
        out.needs_reanalysis = true;
    }

    if !schema_bindings.is_empty() {
        out.schema_bindings = Some(schema_bindings);
    }
    Ok(out)
}

fn validate_procedure_predicate_columns(
    fragment: &ExpressionFragment,
    schema: &Schema,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let names_match = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
    };
    let preview = fragment.to_eval_graph().map_err(PlanBackendError::from)?;
    let Some(&root) = fragment.roots.first() else {
        return Ok(());
    };
    let mut stack = vec![(root, Vec::<String>::new())];
    while let Some((expr_id, lambda_vars)) = stack.pop() {
        let Some(expr) = preview.expression(expr_id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                let Some(raw) = preview.symbols().get(u.name) else {
                    continue;
                };
                if u.qualifier.is_empty() {
                    let in_lambda = lambda_vars.iter().any(|p| names_match(p, raw));
                    let in_schema = schema.fields().iter().any(|f| names_match(f.name(), raw));
                    if !in_lambda && !in_schema {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[UNRESOLVED_COLUMN] cannot resolve column `{raw}` in procedure predicate"
                        )));
                    }
                } else if let Some(first) = preview.symbols().get(u.qualifier[0]) {
                    let in_lambda = lambda_vars.iter().any(|p| names_match(p, first));
                    let in_schema = schema.fields().iter().any(|f| names_match(f.name(), first));
                    if !in_lambda && !in_schema {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[UNRESOLVED_COLUMN] cannot resolve column `{first}.{raw}` in procedure predicate"
                        )));
                    }
                }
            }
            ExpressionKind::Lambda(lambda) => {
                let mut next_vars = lambda_vars;
                for param in &lambda.parameters {
                    if let Some(&last_sym) = param.name.last()
                        && let Some(name) = preview.symbols().get(last_sym)
                    {
                        next_vars.push(name.to_string());
                    }
                }
                stack.push((lambda.body, next_vars));
            }
            _ => {
                let mut children = Vec::new();
                expr.push_children(&mut children);
                for child in children {
                    stack.push((child, lambda_vars.clone()));
                }
            }
        }
    }
    Ok(())
}
