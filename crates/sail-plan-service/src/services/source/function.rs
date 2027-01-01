// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use chrono::{DateTime, SecondsFormat};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::ScalarValue;
use sail_catalog::manager::CatalogManager;
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_function::scalar::datetime::timestamp::TimestampParser;
use sail_plan_analyzer::analysis::{ExternalViewDescription, ResolvedSourcePayload};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::FunctionLookupStep;
use sail_plan_core::graph::{
    BinaryOperator, CallArgument, Deferred, Empty, ExpressionFragment, ExpressionId,
    ExpressionKind, Origin, PlanGraph, PlanRoot, Project, Range, Relation, RelationKind,
    SelectItem, UnaryOperator, Value,
};
use sail_plan_engine::runtime::SourceLookupRequest;
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::compile;
use crate::config::next_operation_id;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{HostTableUdf, PlanningOperation, parse_multipart_identifier};
use crate::services::function::{ConstantEvalOutcome, evaluate_constant_expression};
use crate::services::source::SourceResolutionContext;
use crate::services::source::catalog::NamedTableRequest;
use crate::services::source::extension::resolve_inline_udtf_extension;
use crate::services::source::helpers::selector_tag;

pub(in crate::services::source) async fn resolve_table_function_source(
    op: &mut PlanningOperation,
    origins: &mut OriginMap,
    scope_id: u32,
    request: &SourceLookupRequest,
    arguments: Option<&ExpressionFragment>,
    argument_names: &[Option<String>],
    table_arguments: &[Option<Box<PlanGraph>>],
    name: &[String],
) -> PlanServiceResult<ResolvedSourcePayload> {
    let site = request.site.0;
    // Follow the centralized candidate precedence from `FunctionResolver` rather than duplicating
    // namespace shadowing rules in table-function resolution.
    let lookup_plan = op.kernels.plan_function_lookup(name, None, false, None);
    for step in lookup_plan {
        match step {
            FunctionLookupStep::CatalogFunction {
                raw_name,
                canonical_name,
            } => {
                if let Ok(manager) = op.context.extension::<CatalogManager>()
                    && let Ok(Some(func)) = manager
                        .get_function(&raw_name)
                        .or_else(|_| manager.get_function(&canonical_name))
                    && let Some(unresolved) = func.inner().downcast_ref::<PySparkUnresolvedUDF>()
                    && matches!(
                        unresolved.eval_type(),
                        PySparkUdfType::Table
                            | PySparkUdfType::ArrowTable
                            | PySparkUdfType::ArrowUdtf
                    )
                {
                    let inline = HostTableUdf {
                        function_name: canonical_name,
                        deterministic: unresolved.deterministic(),
                        return_type: unresolved.output_type().cloned(),
                        eval_type: unresolved.eval_type(),
                        command: unresolved.command().to_vec(),
                        python_version: unresolved.python_version().to_string(),
                        arguments: arguments.cloned().map(Box::new),
                        argument_names: argument_names.to_vec(),
                        table_arguments: table_arguments.to_vec(),
                    };
                    return resolve_inline_udtf_extension(op, scope_id, site, &inline).await;
                }
            }
            FunctionLookupStep::Builtin(discovered) => {
                if discovered.canonical_name == "range"
                    && argument_names.iter().all(Option::is_none)
                    && let Some(range) = arguments.and_then(try_resolve_range_from_fragment)
                {
                    let mut fragment =
                        PlanGraph::from_empty(op.plan_context(), false, Origin::none());
                    let relation = fragment
                        .add_relation(Relation::new(RelationKind::Range(range), Origin::none()))
                        .map_err(|e| {
                            PlanServiceError::InvalidInput(format!("failed to build range: {e:?}"))
                        })?;
                    fragment.set_relation_root(relation).map_err(|e| {
                        PlanServiceError::InvalidInput(format!("failed to set range root: {e:?}"))
                    })?;
                    return Ok(ResolvedSourcePayload::View(ExternalViewDescription {
                        fragment: Box::new(fragment),
                        alias: None,
                        column_names: Vec::new(),
                        view_identity: None,
                    }));
                }
                if discovered.capabilities.is_generator {
                    let mut fragment =
                        PlanGraph::from_empty(op.plan_context(), false, Origin::none());
                    let empty_id = fragment
                        .add_relation_detached(Relation::new(
                            RelationKind::Empty(Empty {
                                produce_one_row: true,
                            }),
                            Origin::none(),
                        ))
                        .map_err(PlanBackendError::from)?;
                    let imported_args = match arguments {
                        Some(arg_frag) => fragment
                            .import_expression_fragment(arg_frag, &[], None)
                            .map_err(PlanBackendError::from)?,
                        None => Vec::new(),
                    };
                    let mut call_args = Vec::with_capacity(imported_args.len());
                    for (idx, expression) in imported_args.into_iter().enumerate() {
                        let arg_name = match argument_names.get(idx).and_then(|n| n.as_deref()) {
                            Some(n) => {
                                Some(fragment.intern_symbol(n).map_err(PlanBackendError::from)?)
                            }
                            None => None,
                        };
                        call_args.push(CallArgument {
                            name: arg_name,
                            expression,
                        });
                    }
                    let name_syms = name
                        .iter()
                        .map(|part| fragment.intern_symbol(part))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(PlanBackendError::from)?;
                    let call_expr = fragment
                        .add_named_call(
                            name_syms,
                            call_args,
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            Origin::none(),
                        )
                        .map_err(PlanBackendError::from)?;
                    let proj_id = fragment
                        .add_relation_detached(Relation::new(
                            RelationKind::Project(Project {
                                input: empty_id,
                                items: vec![SelectItem::Expression {
                                    expression: call_expr,
                                    alias: None,
                                    metadata: None,
                                }],
                            }),
                            Origin::none(),
                        ))
                        .map_err(PlanBackendError::from)?;
                    fragment
                        .set_relation_root(proj_id)
                        .map_err(PlanBackendError::from)?;
                    return Ok(ResolvedSourcePayload::View(ExternalViewDescription {
                        fragment: Box::new(fragment),
                        alias: None,
                        column_names: Vec::new(),
                        view_identity: None,
                    }));
                }
            }
            FunctionLookupStep::InlineUdf(_) | FunctionLookupStep::SessionFunction { .. } => {}
        }
    }

    if let [func_name] = name {
        let lower = func_name.to_ascii_lowercase();
        if lower == "table_changes" || lower == "table_changes_by_path" {
            return resolve_delta_cdf_table_function(
                op,
                origins,
                scope_id,
                request,
                &lower,
                arguments,
                argument_names.len(),
            )
            .await;
        }
    }

    Err(PlanServiceError::Unsupported(format!(
        "table function {} is not yet supported in unified planner",
        name.join(".")
    )))
}

async fn resolve_delta_cdf_table_function(
    op: &mut PlanningOperation,
    origins: &mut OriginMap,
    scope_id: u32,
    request: &SourceLookupRequest,
    function: &str,
    arguments: Option<&ExpressionFragment>,
    arg_count: usize,
) -> PlanServiceResult<ResolvedSourcePayload> {
    if !(2..=3).contains(&arg_count) {
        return Err(PlanServiceError::InvalidInput(format!(
            "{function} requires 2 or 3 arguments: a table name or path, a starting boundary, and an optional ending boundary"
        )));
    }
    let Some(fragment) = arguments else {
        return Err(PlanServiceError::InvalidInput(format!(
            "{function} requires a constant starting boundary"
        )));
    };
    let target_is_literal = fragment
        .roots
        .first()
        .and_then(|id| fragment.expressions.get(id.0 as usize))
        .is_some_and(|expr| {
            matches!(
                expr.kind,
                ExpressionKind::Literal(_) | ExpressionKind::Placeholder { .. }
            )
        });
    if !target_is_literal {
        return Err(PlanServiceError::InvalidInput(format!(
            "{function} requires a string literal table name or path"
        )));
    }

    let mut eval_graph = fragment.to_eval_graph().map_err(PlanBackendError::from)?;
    let PlanRoot::Relation(empty_id) = eval_graph.root() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "{function} arguments produced invalid evaluation plan"
        )));
    };
    let proj_items = fragment
        .roots
        .iter()
        .map(|&expression| SelectItem::Expression {
            expression,
            alias: None,
            metadata: None,
        })
        .collect();
    let proj_id = eval_graph
        .add_relation(Relation::new(
            RelationKind::Project(Project {
                input: empty_id,
                items: proj_items,
            }),
            fragment.origin,
        ))
        .map_err(PlanBackendError::from)?;
    eval_graph
        .set_relation_root(proj_id)
        .map_err(PlanBackendError::from)?;
    let mut child_eval = op.eval_context.clone();
    child_eval.operation_id = next_operation_id();
    eval_graph.set_operation_id(child_eval.operation_id);
    let mut child_op = PlanningOperation::with_snapshot(
        &op.context,
        &op.config,
        Arc::clone(&op.kernels),
        child_eval,
        op.catalog_state.clone(),
        op.sql_frontend.clone(),
    );
    let analyzed = Box::pin(compile::analyze(&mut child_op, eval_graph)).await?;
    let analyzed_graph = analyzed.graph();
    let PlanRoot::Relation(analyzed_root) = analyzed_graph.root() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "{function} arguments produced invalid analyzed plan"
        )));
    };
    let Some(RelationKind::Project(proj)) = analyzed_graph.relation(analyzed_root).map(|r| &r.kind)
    else {
        return Err(PlanServiceError::InvalidInput(format!(
            "{function} arguments produced invalid projection"
        )));
    };
    let mut evaluated = Vec::with_capacity(proj.items.len());
    for (idx, item) in proj.items.iter().enumerate() {
        let SelectItem::Expression { expression, .. } = item else {
            return Err(PlanServiceError::InvalidInput(format!(
                "{function} argument {idx} is invalid"
            )));
        };
        let scalar = match evaluate_constant_expression(
            analyzed_graph,
            *expression,
            child_op.kernels.as_ref(),
            &child_op.registry,
        ) {
            ConstantEvalOutcome::Value(v) => v,
            ConstantEvalOutcome::NotFoldable => {
                if idx == 0 {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "{function} requires a string literal table name or path"
                    )));
                }
                let prefix = if idx == 1 { "starting" } else { "ending" };
                return Err(PlanServiceError::InvalidInput(format!(
                    "{function} requires a constant {prefix} boundary"
                )));
            }
            ConstantEvalOutcome::Error(err) => return Err(err),
        };
        evaluated.push(scalar);
    }

    let target = evaluated
        .remove(0)
        .try_as_str()
        .flatten()
        .map(str::to_owned)
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "{function} requires a string literal table name or path"
            ))
        })?;

    let mut options = vec![("readChangeFeed".to_string(), "true".to_string())];
    for (prefix, value) in ["starting", "ending"].into_iter().zip(evaluated) {
        if value.is_null() {
            return Err(PlanServiceError::InvalidInput(format!(
                "{function} {prefix} boundary cannot be NULL"
            )));
        }
        let opt = match &value {
            ScalarValue::Int32(_) | ScalarValue::Int64(_) => {
                (format!("{prefix}Version"), value.to_string())
            }
            v if let Some(Some(text)) = v.try_as_str() => {
                let micros = TimestampParser::Ltz {
                    default_timezone: op.config.session_timezone.clone(),
                }
                .parse_unformatted(text)
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let datetime = DateTime::from_timestamp_micros(micros).ok_or_else(|| {
                    PlanServiceError::InvalidInput("CDF boundary timestamp is out of range".into())
                })?;
                (
                    format!("{prefix}Timestamp"),
                    datetime.to_rfc3339_opts(SecondsFormat::Micros, true),
                )
            }
            v if let DataType::Timestamp(_, Some(zone)) = v.data_type() => {
                let cast = v
                    .cast_to(&DataType::Timestamp(TimeUnit::Microsecond, Some(zone)))
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let micros = i64::try_from(cast)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let datetime = DateTime::from_timestamp_micros(micros).ok_or_else(|| {
                    PlanServiceError::InvalidInput("CDF boundary timestamp is out of range".into())
                })?;
                (
                    format!("{prefix}Timestamp"),
                    datetime.to_rfc3339_opts(SecondsFormat::Micros, true),
                )
            }
            other => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "{function} {prefix} boundary must be INT, BIGINT, STRING or TIMESTAMP, got {}",
                    other.data_type()
                )));
            }
        };
        options.push(opt);
    }

    let resolution = SourceResolutionContext {
        context: &op.context,
        config: &op.config,
        eval_context: &op.eval_context,
        kernels: Arc::clone(&op.kernels),
        sql_frontend: op.sql_frontend.clone(),
        listing_planner: Arc::clone(&op.listing_planner),
        scope_id,
        selector_key: selector_tag(&request.selector),
        selector: &request.selector,
        metadata_references: &request.metadata_references,
    };
    let catalog_state = &mut op.catalog_state;
    let registry = &mut op.registry;

    let path = if function == "table_changes" {
        let parts = parse_multipart_identifier(&target)?;
        match parts.as_slice() {
            [format, path]
                if format.eq_ignore_ascii_case("delta")
                    && (std::path::Path::new(path).is_absolute() || path.contains(":/")) =>
            {
                path.clone()
            }
            _ => {
                return resolution
                    .resolve_named_table(
                        registry,
                        catalog_state,
                        origins,
                        NamedTableRequest {
                            parent_origin: request.origin,
                            parts,
                            options,
                            format_required: Some("delta"),
                        },
                    )
                    .await;
            }
        }
    } else {
        target
    };
    let desc = resolution
        .resolve_data_source_by_path(
            registry,
            catalog_state,
            "delta".to_string(),
            vec![path],
            options,
            None,
        )
        .await?;
    Ok(ResolvedSourcePayload::Table(desc))
}

fn try_resolve_range_from_fragment(fragment: &ExpressionFragment) -> Option<Range> {
    let vals: Vec<i64> = fragment
        .roots
        .iter()
        .map(|&root| try_extract_fragment_i64(fragment, root))
        .collect::<Option<Vec<_>>>()?;
    match vals.as_slice() {
        [end] => Some(Range {
            start: 0,
            end: *end,
            step: 1,
            num_partitions: None,
        }),
        [start, end] => Some(Range {
            start: *start,
            end: *end,
            step: 1,
            num_partitions: None,
        }),
        [start, end, step] => Some(Range {
            start: *start,
            end: *end,
            step: *step,
            num_partitions: None,
        }),
        [start, end, step, num_partitions] => Some(Range {
            start: *start,
            end: *end,
            step: *step,
            num_partitions: Some((*num_partitions).max(1) as u32),
        }),
        _ => None,
    }
}

fn try_extract_fragment_i64(fragment: &ExpressionFragment, expr_id: ExpressionId) -> Option<i64> {
    let expr = fragment.expressions.get(expr_id.0 as usize)?;
    match &expr.kind {
        ExpressionKind::Literal(tv) => {
            let vid = tv.value?;
            match fragment.values.get(vid)? {
                Value::Int8(v) => Some(i64::from(*v)),
                Value::Int16(v) => Some(i64::from(*v)),
                Value::Int32(v) => Some(i64::from(*v)),
                Value::Int64(v) => Some(*v),
                Value::UInt8(v) => Some(i64::from(*v)),
                Value::UInt16(v) => Some(i64::from(*v)),
                Value::UInt32(v) => Some(i64::from(*v)),
                Value::UInt64(v) => i64::try_from(*v).ok(),
                _ => None,
            }
        }
        ExpressionKind::Unary {
            operator: UnaryOperator::Negate,
            expression,
        } => try_extract_fragment_i64(fragment, *expression).and_then(i64::checked_neg),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            let l = try_extract_fragment_i64(fragment, *left)?;
            let r = try_extract_fragment_i64(fragment, *right)?;
            match operator {
                BinaryOperator::Add => l.checked_add(r),
                BinaryOperator::Subtract => l.checked_sub(r),
                BinaryOperator::Multiply => l.checked_mul(r),
                BinaryOperator::Divide => {
                    if r == 0 {
                        None
                    } else {
                        l.checked_div(r)
                    }
                }
                BinaryOperator::Modulo => {
                    if r == 0 {
                        None
                    } else {
                        l.checked_rem(r)
                    }
                }
                _ => None,
            }
        }
        ExpressionKind::Cast(cast) => {
            if let Some(v) = try_extract_fragment_i64(fragment, cast.expression) {
                return Some(v);
            }
            let inner = fragment.expressions.get(cast.expression.0 as usize)?;
            if let ExpressionKind::Literal(tv) = &inner.kind
                && let Some(vid) = tv.value
                && let Some(Value::Utf8(sym)) = fragment.values.get(vid)
                && let Some(s) = fragment.symbols.get(*sym)
            {
                return s.trim().parse::<i64>().ok();
            }
            None
        }
        ExpressionKind::FunctionCall(call) => {
            let Deferred::Pending(syntax) = &call.function else {
                return None;
            };
            let fn_name = syntax
                .name
                .last()
                .and_then(|sym| fragment.symbols.get(*sym))?;
            match call.arguments.as_slice() {
                [arg] if fn_name == "-" => {
                    try_extract_fragment_i64(fragment, arg.expression).and_then(i64::checked_neg)
                }
                [arg] if fn_name == "+" => try_extract_fragment_i64(fragment, arg.expression),
                [a, b] => {
                    let l = try_extract_fragment_i64(fragment, a.expression)?;
                    let r = try_extract_fragment_i64(fragment, b.expression)?;
                    match fn_name {
                        "+" => l.checked_add(r),
                        "-" => l.checked_sub(r),
                        "*" => l.checked_mul(r),
                        "/" | "div" if r != 0 => l.checked_div(r),
                        "%" | "mod" if r != 0 => l.checked_rem(r),
                        _ => None,
                    }
                }
                _ => None,
            }
        }
        _ => None,
    }
}
