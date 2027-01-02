// SPDX-License-Identifier: Apache-2.0

use sail_catalog::manager::CatalogManager;
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::{ExternalViewDescription, ResolvedSourcePayload};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::FunctionLookupStep;
use sail_plan_core::graph::{
    CallArgument, Empty, ExpressionFragment, ExpressionId, ExpressionKind, Origin, PlanGraph,
    Project, Range, Relation, RelationKind, SelectItem, UnaryOperator, Value,
};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{HostTableUdf, PlanningOperation};
use crate::services::source::extension::resolve_inline_udtf_extension;

pub(in crate::services::source) async fn resolve_table_function_source(
    op: &mut PlanningOperation,
    scope_id: u32,
    site: u32,
    arguments: Option<&ExpressionFragment>,
    argument_names: &[Option<String>],
    name: &[String],
) -> PlanServiceResult<ResolvedSourcePayload> {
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

    Err(PlanServiceError::Unsupported(format!(
        "table function {} is not yet supported in unified planner",
        name.join(".")
    )))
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
        _ => None,
    }
}
