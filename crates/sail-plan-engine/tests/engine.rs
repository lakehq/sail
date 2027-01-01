// SPDX-License-Identifier: Apache-2.0

use sail_plan_analyzer::analysis::{
    ExternalFunctionBinding, ExternalSourceDescription, ExternalViewDescription,
    ResolvedSourcePayload,
};
use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{
    BinaryOperator, CallArgument, ColumnReference, DataType, DataTypeId, Deferred, Expression,
    ExpressionKind, ExpressionProperties, Field, Filter, FunctionInvocationCapabilities,
    FunctionKind, FunctionOptions, Join, JoinCriteriaSyntax, JoinKind, Origin, OriginId,
    PlanContext, PlanGraph, Project, Relation, RelationKind, Scan, Schema, SelectItem, SiteId,
    SnapshotSelector, SourceCapabilities, SourceSyntax, SymbolId, SymbolTable, TypedValue,
    UnresolvedColumn, Value, ValueStore,
};
use sail_plan_engine::runtime::{
    RequestId, RequestKind, RequestPayload, Response, ResponsePayload, ScanReadLookupResponse,
    ScopeId, SourceLookupSyntax,
};
use sail_plan_engine::schedule::{
    PlanningOutput, PlanningProgress, ScheduleMode, advance, cancel, resume, start,
    start_observable,
};
use sail_plan_optimizer::physical::FilterPushdownStatus;

fn build_sample_query_graph(context: PlanContext) -> Result<PlanGraph, PlanError> {
    let mut graph = PlanGraph::from_empty(context, false, Origin::none());
    let table = graph.intern_symbol("items")?;
    let id_column = graph.intern_symbol("id")?;
    let value_column = graph.intern_symbol("val")?;

    let scan_id = graph.add_relation_detached(Relation::new(
        RelationKind::Scan(Scan {
            site: SiteId(0),
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: vec![table],
                options: vec![],
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
        }),
        Origin::none(),
    ))?;

    let id_reference = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![],
            name: id_column,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        Origin::none(),
    ))?;
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let ten_value = graph.add_value(Value::Int64(10))?;
    let ten_literal = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(ten_value),
        }),
        Origin::none(),
    ))?;
    let predicate = graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: id_reference,
            right: ten_literal,
        },
        Origin::none(),
    ))?;
    let filter_id = graph.add_relation_detached(Relation::new(
        RelationKind::Filter(Filter {
            input: scan_id,
            predicate,
        }),
        Origin::none(),
    ))?;

    let value_reference = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![],
            name: value_column,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        Origin::none(),
    ))?;
    let project_id = graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: filter_id,
            items: vec![SelectItem::Expression {
                expression: value_reference,
                alias: None,
                metadata: None,
            }],
        }),
        Origin::none(),
    ))?;

    graph.set_relation_root(project_id)?;
    Ok(graph)
}

fn sample_source_description() -> Result<ExternalSourceDescription, PlanError> {
    let mut symbols = SymbolTable::new();
    let key_format = symbols.intern("parquet")?;
    let key_identifier = symbols.intern("items")?;
    let id_column = symbols.intern("id")?;
    let value_column = symbols.intern("val")?;
    let extra_column = symbols.intern("extra")?;
    let data_types = vec![DataType::Int64, DataType::Utf8];
    Ok(ExternalSourceDescription {
        symbols,
        data_types,
        key_format,
        key_identifier,
        schema: Schema::new(vec![
            Field::new(id_column, DataTypeId(0), true),
            Field::new(value_column, DataTypeId(1), true),
            Field::new(extra_column, DataTypeId(1), true),
        ]),
        capabilities: SourceCapabilities::batch_default(),
        primary_key: Vec::new(),
        snapshot_version: None,
        snapshot_row_count_exact: None,
    })
}

#[test]
fn test_analyze_suspends_for_source_only() -> Result<(), PlanError> {
    let graph = build_sample_query_graph(PlanContext::default())?;
    let step = start(ScheduleMode::Analyze, graph);
    let PlanningProgress::Suspended {
        state, requests, ..
    } = step
    else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].kind, RequestKind::ResolveSource);

    let response = Response {
        id: requests[0].id,
        operation_id: requests[0].operation_id,
        scope: requests[0].scope,
        kind: requests[0].kind,
        payload: ResponsePayload::SourceResolved(
            sail_plan_analyzer::analysis::ResolvedSourcePayload::Table(sample_source_description()?),
        ),
    };
    let step = resume(state, vec![response]);
    let PlanningProgress::Complete(PlanningOutput::Analyzed(analyzed)) = step else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    assert!(analyzed.graph().is_valid_storage());
    Ok(())
}

#[test]
fn test_compile_inexact_vs_exact_pushdown_and_projection_pruning() -> Result<(), PlanError> {
    for (status, expect_filter_node, expected_scan_projection) in [
        (FilterPushdownStatus::Exact, false, Some(vec![1])),
        (FilterPushdownStatus::Inexact, true, Some(vec![0, 1])),
    ] {
        let graph = build_sample_query_graph(PlanContext::default())?;
        let PlanningProgress::Suspended {
            state, requests, ..
        } = start(ScheduleMode::Compile, graph)
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].kind, RequestKind::ResolveSource);
        let response = Response {
            id: requests[0].id,
            operation_id: requests[0].operation_id,
            scope: requests[0].scope,
            kind: requests[0].kind,
            payload: ResponsePayload::SourceResolved(
                sail_plan_analyzer::analysis::ResolvedSourcePayload::Table(
                    sample_source_description()?,
                ),
            ),
        };
        let PlanningProgress::Suspended {
            state, requests, ..
        } = resume(state, vec![response])
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].kind, RequestKind::PlanScanRead);
        let response = Response {
            id: requests[0].id,
            operation_id: requests[0].operation_id,
            scope: requests[0].scope,
            kind: requests[0].kind,
            payload: ResponsePayload::ScanReadPlanned(ScanReadLookupResponse::simple(
                vec![status],
                1,
            )),
        };
        let PlanningProgress::Complete(PlanningOutput::Physical(physical)) =
            resume(state, vec![response])
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let graph = physical.graph();
        check_dispatch_constraints(graph)?;
        let has_filter = graph
            .relations()
            .iter()
            .any(|relation| matches!(relation.kind, RelationKind::Filter(_)));
        assert_eq!(has_filter, expect_filter_node);
        let scan_projection = graph
            .relations()
            .iter()
            .find_map(|relation| match &relation.kind {
                RelationKind::Scan(scan) => {
                    scan.read.as_ready().map(|read| read.projection.clone())
                }
                _ => None,
            });
        assert_eq!(scan_projection, Some(expected_scan_projection));
    }
    Ok(())
}

#[test]
fn test_rejects_stale_request_id_and_supports_cancellation() -> Result<(), PlanError> {
    // 1. Stale or mismatched RequestId must fail with InvalidResponse.
    let graph = build_sample_query_graph(PlanContext::default())?;
    let PlanningProgress::Suspended {
        state, requests, ..
    } = start(ScheduleMode::Analyze, graph)
    else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    let bad_response = Response {
        id: RequestId(requests[0].id.0 + 999),
        operation_id: requests[0].operation_id,
        scope: requests[0].scope,
        kind: requests[0].kind,
        payload: ResponsePayload::SourceResolved(
            sail_plan_analyzer::analysis::ResolvedSourcePayload::Table(sample_source_description()?),
        ),
    };
    assert!(matches!(
        resume(state, vec![bad_response]),
        PlanningProgress::Failed(PlanError::InvalidResponse { .. })
    ));

    // 2. Explicit cancellation returns active scopes for host cleanup.
    let graph = build_sample_query_graph(PlanContext::default())?;
    let PlanningProgress::Suspended { state, .. } = start(ScheduleMode::Analyze, graph) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    let retired = cancel(state);
    assert!(retired.contains(&ScopeId(0)));
    Ok(())
}

#[test]
fn test_response_validation_preserves_origin_and_rejects_wrong_scope_or_duplicate()
-> Result<(), PlanError> {
    let build_graph_with_origin = || -> Result<PlanGraph, PlanError> {
        let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
        let table = graph.intern_symbol("items")?;
        let scan_id = graph.add_relation_detached(Relation::new(
            RelationKind::Scan(Scan {
                site: SiteId(0),
                source: Deferred::Pending(SourceSyntax::NamedTable {
                    name: vec![table],
                    options: vec![],
                }),
                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                read: Deferred::pending(),
            }),
            Origin::new(OriginId(42)),
        ))?;
        graph.set_relation_root(scan_id)?;
        Ok(graph)
    };

    // Wrong scope fails with originating OriginId(42).
    {
        let PlanningProgress::Suspended {
            state, requests, ..
        } = start(ScheduleMode::Analyze, build_graph_with_origin()?)
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let bad = Response {
            id: requests[0].id,
            operation_id: requests[0].operation_id,
            scope: ScopeId(requests[0].scope.0 + 1),
            kind: requests[0].kind,
            payload: ResponsePayload::SourceResolved(
                sail_plan_analyzer::analysis::ResolvedSourcePayload::Table(
                    sample_source_description()?,
                ),
            ),
        };
        assert!(matches!(
            resume(state, vec![bad]),
            PlanningProgress::Failed(PlanError::InvalidResponse {
                origin: Origin {
                    id: Some(OriginId(42))
                }
            })
        ));
    }

    // Duplicate response fails with originating OriginId(42).
    {
        let PlanningProgress::Suspended {
            state, requests, ..
        } = start(ScheduleMode::Analyze, build_graph_with_origin()?)
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let resp = Response {
            id: requests[0].id,
            operation_id: requests[0].operation_id,
            scope: requests[0].scope,
            kind: requests[0].kind,
            payload: ResponsePayload::SourceResolved(
                sail_plan_analyzer::analysis::ResolvedSourcePayload::Table(
                    sample_source_description()?,
                ),
            ),
        };
        assert!(matches!(
            resume(state, vec![resp.clone(), resp]),
            PlanningProgress::Failed(PlanError::InvalidResponse {
                origin: Origin {
                    id: Some(OriginId(42))
                }
            })
        ));
    }

    // Wrong payload kind fails with originating OriginId(42).
    {
        let PlanningProgress::Suspended {
            state, requests, ..
        } = start(ScheduleMode::Analyze, build_graph_with_origin()?)
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let bad = Response {
            id: requests[0].id,
            operation_id: requests[0].operation_id,
            scope: requests[0].scope,
            kind: requests[0].kind,
            payload: ResponsePayload::ScanReadPlanned(ScanReadLookupResponse::simple(vec![], 1)),
        };
        assert!(matches!(
            resume(state, vec![bad]),
            PlanningProgress::Failed(PlanError::InvalidResponse {
                origin: Origin {
                    id: Some(OriginId(42))
                }
            })
        ));
    }

    Ok(())
}

#[test]
fn test_scan_pushdown_fragment_with_mixed_exact_inexact_unsupported_statuses()
-> Result<(), PlanError> {
    let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let table = graph.intern_symbol("items")?;
    let id_column = graph.intern_symbol("id")?;
    let val_column = graph.intern_symbol("val")?;

    let scan_id = graph.add_relation_detached(Relation::new(
        RelationKind::Scan(Scan {
            site: SiteId(0),
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: vec![table],
                options: vec![],
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
        }),
        Origin::new(OriginId(7)),
    ))?;

    let int64_ty = graph.add_data_type(DataType::Int64)?;
    let utf8_ty = graph.add_data_type(DataType::Utf8)?;
    let id_ref = graph.add_unresolved_column(vec![], id_column, None, false, Origin::none())?;
    let val_ref = graph.add_unresolved_column(vec![], val_column, None, false, Origin::none())?;
    let v1 = graph.add_value(Value::Int64(1))?;
    let v100 = graph.add_value(Value::Int64(100))?;
    let s_abc = graph.intern_symbol("abc")?;
    let v_abc = graph.add_value(Value::Utf8(s_abc))?;

    let lit1 = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int64_ty,
            value: Some(v1),
        }),
        Origin::none(),
    ))?;
    let lit100 = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int64_ty,
            value: Some(v100),
        }),
        Origin::none(),
    ))?;
    let lit_abc = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: utf8_ty,
            value: Some(v_abc),
        }),
        Origin::none(),
    ))?;

    let p1 = graph.add_binary(BinaryOperator::GreaterThan, id_ref, lit1, Origin::none())?;
    let p2 = graph.add_binary(BinaryOperator::LessThan, id_ref, lit100, Origin::none())?;
    let p3 = graph.add_binary(BinaryOperator::Equal, val_ref, lit_abc, Origin::none())?;
    let p12 = graph.add_binary(BinaryOperator::And, p1, p2, Origin::none())?;
    let p123 = graph.add_binary(BinaryOperator::And, p12, p3, Origin::none())?;

    let filter_id = graph.add_relation_detached(Relation::new(
        RelationKind::Filter(Filter {
            input: scan_id,
            predicate: p123,
        }),
        Origin::none(),
    ))?;
    graph.set_relation_root(filter_id)?;

    let PlanningProgress::Suspended {
        state, requests, ..
    } = start(ScheduleMode::Compile, graph)
    else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    let source_resp = Response {
        id: requests[0].id,
        operation_id: requests[0].operation_id,
        scope: requests[0].scope,
        kind: requests[0].kind,
        payload: ResponsePayload::SourceResolved(
            sail_plan_analyzer::analysis::ResolvedSourcePayload::Table(sample_source_description()?),
        ),
    };
    let PlanningProgress::Suspended {
        state, requests, ..
    } = resume(state, vec![source_resp])
    else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    assert_eq!(requests.len(), 1);
    let RequestPayload::PlanScanRead(scan_req) = &requests[0].payload else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    assert_eq!(scan_req.origin, Origin::new(OriginId(7)));
    assert_eq!(scan_req.candidate_indices, vec![0, 1, 2]);
    let fragment = scan_req
        .filter_fragment
        .as_ref()
        .ok_or(PlanError::InvalidFragment {
            origin: Origin::none(),
        })?;
    assert_eq!(fragment.roots.len(), 3);
    assert!(fragment.input_schema.is_some());
    assert!(fragment.to_eval_graph()?.is_valid_storage());

    // Mixed Exact + Inexact + Unsupported statuses.
    let read_resp = Response {
        id: requests[0].id,
        operation_id: requests[0].operation_id,
        scope: requests[0].scope,
        kind: requests[0].kind,
        payload: ResponsePayload::ScanReadPlanned(ScanReadLookupResponse::simple(
            vec![
                FilterPushdownStatus::Exact,
                FilterPushdownStatus::Inexact,
                FilterPushdownStatus::Unsupported,
            ],
            2,
        )),
    };
    let PlanningProgress::Complete(PlanningOutput::Physical(physical)) =
        resume(state, vec![read_resp])
    else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    check_dispatch_constraints(physical.graph())?;
    let pushed_count = physical
        .graph()
        .relations()
        .iter()
        .find_map(|rel| match &rel.kind {
            RelationKind::Scan(scan) => scan
                .read
                .as_ready()
                .map(|read| (read.pushed_filters.len(), read.partition_count)),
            _ => None,
        });
    // Exact and Inexact are pushed to scan (2 pushed), while Inexact and Unsupported remain in Filter.
    assert_eq!(pushed_count, Some((2, 2)));
    assert!(
        physical
            .graph()
            .relations()
            .iter()
            .any(|rel| matches!(rel.kind, RelationKind::Filter(_)))
    );
    Ok(())
}

fn build_scan_fragment(table_name: &str) -> Result<(PlanGraph, SymbolId), PlanError> {
    let mut g = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let tbl = g.intern_symbol(table_name)?;
    let site = g.allocate_site_id()?;
    let scan_id = g.add_relation_detached(Relation::new(
        RelationKind::Scan(Scan {
            site,
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: vec![tbl],
                options: vec![],
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
        }),
        Origin::none(),
    ))?;
    g.set_relation_root(scan_id)?;
    Ok((g, tbl))
}

#[test]
fn test_view_cycle_detection_vs_independent_sibling_views_and_deep_nesting() -> Result<(), PlanError>
{
    let invalid = || PlanError::InvalidResponse {
        origin: Origin::none(),
    };

    // 1. Self-recursive view (`self_v -> self_v`) fails immediately with CycleDetected.
    {
        let (graph, _) = build_scan_fragment("self_v")?;
        let mut progress = start(ScheduleMode::Analyze, graph);
        let mut detected = false;
        for _ in 0..8 {
            match progress {
                PlanningProgress::Suspended {
                    state, requests, ..
                } => {
                    let mut responses = Vec::with_capacity(requests.len());
                    for req in requests {
                        let (mut frag, _) = build_scan_fragment("self_v")?;
                        let view_id = frag.intern_symbol("view:self_v")?;
                        responses.push(Response {
                            id: req.id,
                            operation_id: req.operation_id,
                            scope: req.scope,
                            kind: req.kind,
                            payload: ResponsePayload::SourceResolved(ResolvedSourcePayload::View(
                                ExternalViewDescription {
                                    fragment: Box::new(frag),
                                    alias: None,
                                    column_names: vec![],
                                    view_identity: Some(view_id),
                                },
                            )),
                        });
                    }
                    progress = resume(state, responses);
                }
                PlanningProgress::Failed(PlanError::CycleDetected { .. }) => {
                    detected = true;
                    break;
                }
                _ => return Err(invalid()),
            }
        }
        assert!(detected, "self-recursive view must fail with CycleDetected");
    }

    // 2. Mutually recursive views (`va -> vb -> va`) fail immediately with CycleDetected.
    {
        let (graph, _) = build_scan_fragment("va")?;
        let mut progress = start(ScheduleMode::Analyze, graph);
        let mut detected = false;
        for _ in 0..8 {
            match progress {
                PlanningProgress::Suspended {
                    state, requests, ..
                } => {
                    let mut responses = Vec::with_capacity(requests.len());
                    for req in requests {
                        let RequestPayload::ResolveSource(src) = &req.payload else {
                            return Err(invalid());
                        };
                        let SourceLookupSyntax::NamedTable { name, .. } = &src.syntax else {
                            return Err(invalid());
                        };
                        let (next_target, key) = if name[0] == "va" {
                            ("vb", "view:va")
                        } else {
                            ("va", "view:vb")
                        };
                        let (mut frag, _) = build_scan_fragment(next_target)?;
                        let view_id = frag.intern_symbol(key)?;
                        responses.push(Response {
                            id: req.id,
                            operation_id: req.operation_id,
                            scope: req.scope,
                            kind: req.kind,
                            payload: ResponsePayload::SourceResolved(ResolvedSourcePayload::View(
                                ExternalViewDescription {
                                    fragment: Box::new(frag),
                                    alias: None,
                                    column_names: vec![],
                                    view_identity: Some(view_id),
                                },
                            )),
                        });
                    }
                    progress = resume(state, responses);
                }
                PlanningProgress::Failed(PlanError::CycleDetected { .. }) => {
                    detected = true;
                    break;
                }
                _ => return Err(invalid()),
            }
        }
        assert!(
            detected,
            "mutually recursive views must fail with CycleDetected"
        );
    }

    // 3. Independent sibling references (`v1 JOIN v1`) succeed without false cycle detection.
    {
        let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
        let v1_sym = graph.intern_symbol("v1")?;
        let s1 = graph.allocate_site_id()?;
        let left = graph.add_relation_detached(Relation::new(
            RelationKind::Scan(Scan {
                site: s1,
                source: Deferred::Pending(SourceSyntax::NamedTable {
                    name: vec![v1_sym],
                    options: vec![],
                }),
                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                read: Deferred::pending(),
            }),
            Origin::none(),
        ))?;
        let s2 = graph.allocate_site_id()?;
        let right = graph.add_relation_detached(Relation::new(
            RelationKind::Scan(Scan {
                site: s2,
                source: Deferred::Pending(SourceSyntax::NamedTable {
                    name: vec![v1_sym],
                    options: vec![],
                }),
                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                read: Deferred::pending(),
            }),
            Origin::none(),
        ))?;
        let join = graph.add_relation_detached(Relation::new(
            RelationKind::Join(Join {
                left,
                right,
                kind: JoinKind::Cross,
                condition: Deferred::Pending(JoinCriteriaSyntax::None),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            Origin::none(),
        ))?;
        graph.set_relation_root(join)?;

        let mut progress = start(ScheduleMode::Analyze, graph);
        loop {
            match progress {
                PlanningProgress::Suspended {
                    state, requests, ..
                } => {
                    let mut responses = Vec::with_capacity(requests.len());
                    for req in requests {
                        let RequestPayload::ResolveSource(src) = &req.payload else {
                            return Err(invalid());
                        };
                        let SourceLookupSyntax::NamedTable { name, .. } = &src.syntax else {
                            return Err(invalid());
                        };
                        let payload = if name[0] == "v1" {
                            let (mut frag, _) = build_scan_fragment("base_tbl")?;
                            let view_id = frag.intern_symbol("view:v1")?;
                            ResolvedSourcePayload::View(ExternalViewDescription {
                                fragment: Box::new(frag),
                                alias: None,
                                column_names: vec![],
                                view_identity: Some(view_id),
                            })
                        } else {
                            ResolvedSourcePayload::Table(sample_source_description()?)
                        };
                        responses.push(Response {
                            id: req.id,
                            operation_id: req.operation_id,
                            scope: req.scope,
                            kind: req.kind,
                            payload: ResponsePayload::SourceResolved(payload),
                        });
                    }
                    progress = resume(state, responses);
                }
                PlanningProgress::Complete(PlanningOutput::Analyzed(_)) => break,
                PlanningProgress::Failed(err) => return Err(err),
                PlanningProgress::Advanced { state, .. } => progress = advance(state),
                _ => return Err(invalid()),
            }
        }
    }

    // 4. Deep view nesting beyond former 512-round source cap (`520` views) succeeds.
    {
        let (graph, _) = build_scan_fragment("v_520")?;
        let mut progress = start(ScheduleMode::Analyze, graph);
        let mut rounds = 0usize;
        loop {
            match progress {
                PlanningProgress::Suspended {
                    state, requests, ..
                } => {
                    rounds += 1;
                    let mut responses = Vec::with_capacity(requests.len());
                    for req in requests {
                        let RequestPayload::ResolveSource(src) = &req.payload else {
                            return Err(invalid());
                        };
                        let SourceLookupSyntax::NamedTable { name, .. } = &src.syntax else {
                            return Err(invalid());
                        };
                        let payload = if let Some(rest) = name[0].strip_prefix("v_") {
                            let n: usize = rest.parse().map_err(|_| invalid())?;
                            let next = if n == 1 {
                                "base_tbl".to_string()
                            } else {
                                format!("v_{}", n - 1)
                            };
                            let (mut frag, _) = build_scan_fragment(&next)?;
                            let view_id = frag.intern_symbol(&format!("view:v_{n}"))?;
                            ResolvedSourcePayload::View(ExternalViewDescription {
                                fragment: Box::new(frag),
                                alias: None,
                                column_names: vec![],
                                view_identity: Some(view_id),
                            })
                        } else {
                            ResolvedSourcePayload::Table(sample_source_description()?)
                        };
                        responses.push(Response {
                            id: req.id,
                            operation_id: req.operation_id,
                            scope: req.scope,
                            kind: req.kind,
                            payload: ResponsePayload::SourceResolved(payload),
                        });
                    }
                    progress = resume(state, responses);
                }
                PlanningProgress::Complete(PlanningOutput::Analyzed(_)) => break,
                PlanningProgress::Failed(err) => return Err(err),
                PlanningProgress::Advanced { state, .. } => progress = advance(state),
                _ => return Err(invalid()),
            }
        }
        assert_eq!(rounds, 521);
    }

    Ok(())
}

#[test]
fn test_deep_function_binding_chain_exceeds_former_256_round_cap() -> Result<(), PlanError> {
    let invalid = || PlanError::InvalidResponse {
        origin: Origin::none(),
    };

    // 280 chained Project layers each invoking an external scalar function over the prior output.
    let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let table = graph.intern_symbol("items")?;
    let id_col = graph.intern_symbol("id")?;
    let inc_fn = graph.intern_symbol("inc")?;
    let scan_site = graph.allocate_site_id()?;
    let mut current = graph.add_relation_detached(Relation::new(
        RelationKind::Scan(Scan {
            site: scan_site,
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: vec![table],
                options: vec![],
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
        }),
        Origin::none(),
    ))?;

    for _ in 0..280 {
        let col_ref = graph.add_unresolved_column(vec![], id_col, None, false, Origin::none())?;
        let call = graph.add_named_call(
            vec![inc_fn],
            vec![CallArgument {
                name: None,
                expression: col_ref,
            }],
            false,
            false,
            None,
            None,
            None,
            vec![],
            Origin::none(),
        )?;
        current = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: current,
                items: vec![SelectItem::Expression {
                    expression: call,
                    alias: Some(id_col),
                    metadata: None,
                }],
            }),
            Origin::none(),
        ))?;
    }
    graph.set_relation_root(current)?;

    let mut progress = start(ScheduleMode::Analyze, graph);
    let mut bind_rounds = 0usize;
    loop {
        match progress {
            PlanningProgress::Suspended {
                state, requests, ..
            } => {
                if requests.iter().any(|r| r.kind == RequestKind::BindFunction) {
                    bind_rounds += 1;
                }
                let mut responses = Vec::with_capacity(requests.len());
                for req in requests {
                    let payload = match req.kind {
                        RequestKind::ResolveSource => ResponsePayload::SourceResolved(
                            ResolvedSourcePayload::Table(sample_source_description()?),
                        ),
                        RequestKind::DiscoverFunction => ResponsePayload::FunctionDiscovered(
                            sail_plan_engine::runtime::FunctionDiscoveryResponse::from_capabilities(
                                FunctionInvocationCapabilities {
                                    is_scalar: true,
                                    is_aggregate: false,
                                    is_window: false,
                                    aggregate_as_window: false,
                                    is_generator: false,
                                    is_outer_generator: false,
                                    generator_shape:
                                        sail_plan_core::graph::GeneratorOutputShape::None,
                                    higher_order_signature:
                                        sail_plan_core::graph::HigherOrderSignature::None,
                                    is_volatile: false,
                                    foldable_at_plan_time: false,
                                    produces_map: false,
                                    preserves_child_map_shape: false,
                                    target_handle: None,
                                },
                            ),
                        ),
                        RequestKind::BindFunction => {
                            let mut symbols = SymbolTable::new();
                            let k = symbols.intern("inc")?;
                            let p = symbols.intern("spark.scalar.inc")?;
                            let out_name = symbols.intern("id")?;
                            ResponsePayload::FunctionBound(ExternalFunctionBinding {
                                symbols,
                                data_types: vec![DataType::Int64],
                                values: ValueStore::new(),
                                key_name: k,
                                key_version: 1,
                                primitive_name: p,
                                primitive_version: 1,
                                kind: FunctionKind::Scalar,
                                options: FunctionOptions::pure_total(),
                                coercions: vec![None],
                                argument_constants: Vec::new(),
                                return_field: Field::new(out_name, DataTypeId(0), true),
                                properties: ExpressionProperties {
                                    constant: false,
                                    volatile: false,
                                    fallible: false,
                                },
                                folded_literal: None,
                                expansion: None,
                            })
                        }
                        _ => return Err(invalid()),
                    };
                    responses.push(Response {
                        id: req.id,
                        operation_id: req.operation_id,
                        scope: req.scope,
                        kind: req.kind,
                        payload,
                    });
                }
                progress = resume(state, responses);
            }
            PlanningProgress::Complete(PlanningOutput::Analyzed(analyzed)) => {
                assert!(analyzed.graph().is_valid_storage());
                break;
            }
            PlanningProgress::Failed(err) => return Err(err),
            PlanningProgress::Advanced { state, .. } => progress = advance(state),
            _ => return Err(invalid()),
        }
    }
    assert_eq!(bind_rounds, 280);
    Ok(())
}

#[test]
fn test_observable_steps_match_ordinary_compile_and_expose_readonly_graph() -> Result<(), PlanError>
{
    let invalid = || PlanError::InvalidResponse {
        origin: Origin::none(),
    };
    let run_compile = |observable: bool| -> Result<(PlanGraph, Vec<String>), PlanError> {
        let graph = build_sample_query_graph(PlanContext::default())?;
        let mut progress = if observable {
            start_observable(ScheduleMode::Compile, graph)
        } else {
            start(ScheduleMode::Compile, graph)
        };
        let mut observed_rules = Vec::new();
        loop {
            match progress {
                PlanningProgress::Advanced { state, step } => {
                    assert!(state.graph().is_valid_storage());
                    assert_eq!(step.scope, state.scope());
                    observed_rules.push(step.rule);
                    progress = advance(state);
                }
                PlanningProgress::Suspended {
                    state, requests, ..
                } => {
                    assert!(state.graph().is_valid_storage());
                    let mut responses = Vec::with_capacity(requests.len());
                    for req in requests {
                        let payload = match req.kind {
                            RequestKind::ResolveSource => ResponsePayload::SourceResolved(
                                ResolvedSourcePayload::Table(sample_source_description()?),
                            ),
                            RequestKind::PlanScanRead => {
                                ResponsePayload::ScanReadPlanned(ScanReadLookupResponse::simple(
                                    vec![FilterPushdownStatus::Exact],
                                    1,
                                ))
                            }
                            _ => return Err(invalid()),
                        };
                        responses.push(Response {
                            id: req.id,
                            operation_id: req.operation_id,
                            scope: req.scope,
                            kind: req.kind,
                            payload,
                        });
                    }
                    progress = resume(state, responses);
                }
                PlanningProgress::Complete(PlanningOutput::Physical(physical)) => {
                    return Ok((physical.into_graph(), observed_rules));
                }
                PlanningProgress::Failed(err) => return Err(err),
                _ => return Err(invalid()),
            }
        }
    };

    let (fast_graph, fast_rules) = run_compile(false)?;
    let (obs_graph, obs_rules) = run_compile(true)?;
    assert!(fast_rules.is_empty());
    assert_eq!(fast_graph, obs_graph);
    assert!(obs_rules.iter().any(|r| r == "DesugarPlan"));
    assert!(obs_rules.iter().any(|r| r == "ResolveColumns"));
    assert!(obs_rules.iter().any(|r| r == "CheckTypes"));
    assert!(obs_rules.iter().any(|r| r == "RewriteSubqueries"));
    assert!(obs_rules.iter().any(|r| r == "ImportScanReads"));
    assert!(obs_rules.iter().any(|r| r == "ValidateExchanges"));
    Ok(())
}

#[test]
fn test_push_down_filter_reports_changes_accurately() -> Result<(), PlanError> {
    use sail_plan_core::graph::{Attribute, RelationSchema};
    use sail_plan_core::rule::TrackedRule;
    use sail_plan_optimizer::logical::PushDownFilter;

    let build_ready_scan = |graph: &mut PlanGraph| -> Result<
        (
            sail_plan_core::graph::RelationId,
            sail_plan_core::graph::AttributeId,
            DataTypeId,
        ),
        PlanError,
    > {
        let int64_ty = graph.add_data_type(DataType::Int64)?;
        let col_a = graph.intern_symbol("a")?;
        let attr_a = graph.allocate_attribute_id()?;
        let format = graph.intern_symbol("parquet")?;
        let ident = graph.intern_symbol("t")?;
        let source_id = graph.add_source(sail_plan_core::graph::SourceDefinition {
            key: sail_plan_core::graph::SourceKey {
                format,
                identifier: ident,
            },
            schema: Schema::new(vec![Field::new(col_a, int64_ty, false)]),
            capabilities: SourceCapabilities::batch_default(),
            primary_key: Vec::new(),
        })?;
        let scan_schema = RelationSchema::new(vec![Attribute {
            id: attr_a,
            field: Field::new(col_a, int64_ty, false),
        }]);
        let scan_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Scan(Scan {
                site: SiteId(0),
                source: Deferred::Ready(source_id),
                snapshot: Deferred::Ready(None),
                read: Deferred::pending(),
            }),
            schema: Deferred::Ready(scan_schema),
            origin: Origin::none(),
        })?;
        Ok((scan_id, attr_a, int64_ty))
    };

    let make_gt_lit = |graph: &mut PlanGraph,
                       attr_id: sail_plan_core::graph::AttributeId,
                       int64_ty: DataTypeId,
                       rhs_val: i64|
     -> Result<sail_plan_core::graph::ExpressionId, PlanError> {
        let bool_ty = graph.add_data_type(DataType::Boolean)?;
        let col_name = graph.intern_symbol("a")?;
        let pred_name = graph.intern_symbol("gt")?;
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
            field: Deferred::Ready(Field::new(col_name, int64_ty, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        })?;
        let v = graph.add_value(Value::Int64(rhs_val))?;
        let lit = graph.add_literal(
            TypedValue {
                data_type: int64_ty,
                value: Some(v),
            },
            col_name,
            Origin::none(),
        )?;
        graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::GreaterThan,
                left: col_expr,
                right: lit,
            },
            field: Deferred::Ready(Field::new(pred_name, bool_ty, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        })
    };

    // 1. Merging adjacent filters must report changed = true, then changed = false on re-run.
    let mut g_merge = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let (scan_id, attr_a, int64_ty) = build_ready_scan(&mut g_merge)?;
    let scan_schema =
        g_merge
            .relation_schema(scan_id)
            .cloned()
            .ok_or(PlanError::InvalidStorage {
                origin: Origin::none(),
            })?;
    let p1 = make_gt_lit(&mut g_merge, attr_a, int64_ty, 1)?;
    let p2 = make_gt_lit(&mut g_merge, attr_a, int64_ty, 2)?;
    let f1 = g_merge.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: scan_id,
            predicate: p1,
        }),
        schema: Deferred::Ready(scan_schema.clone()),
        origin: Origin::none(),
    })?;
    let f2 = g_merge.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: f1,
            predicate: p2,
        }),
        schema: Deferred::Ready(scan_schema),
        origin: Origin::none(),
    })?;
    g_merge.set_relation_root(f2)?;
    let (g_merge_after, changed) = PushDownFilter.apply_tracked(g_merge)?;
    assert!(changed, "merging adjacent filters must report progress");
    let (g_merge_second, changed_second) = PushDownFilter.apply_tracked(g_merge_after)?;
    assert!(
        !changed_second,
        "second pass on merged filter must report no change"
    );
    let _ = g_merge_second;

    // 2. Pushing a pure predicate through a passthrough projection must report changed = true,
    //    then changed = false on re-run.
    let mut g_proj = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let (scan_id, attr_a, int64_ty) = build_ready_scan(&mut g_proj)?;
    let col_a = g_proj.intern_symbol("a")?;
    let attr_a_proj = g_proj.allocate_attribute_id()?;
    let col_ref = g_proj.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(attr_a)),
        field: Deferred::Ready(Field::new(col_a, int64_ty, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let proj_schema = RelationSchema::new(vec![Attribute {
        id: attr_a_proj,
        field: Field::new(col_a, int64_ty, false),
    }]);
    let proj_id = g_proj.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: scan_id,
            items: vec![SelectItem::Expression {
                expression: col_ref,
                alias: Some(col_a),
                metadata: None,
            }],
        }),
        schema: Deferred::Ready(proj_schema.clone()),
        origin: Origin::none(),
    })?;
    let pred = make_gt_lit(&mut g_proj, attr_a_proj, int64_ty, 5)?;
    let filt_id = g_proj.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: proj_id,
            predicate: pred,
        }),
        schema: Deferred::Ready(proj_schema),
        origin: Origin::none(),
    })?;
    g_proj.set_relation_root(filt_id)?;
    let (g_proj_after, changed) = PushDownFilter.apply_tracked(g_proj)?;
    assert!(
        changed,
        "pushing through passthrough projection must report progress"
    );
    let (_, changed_second) = PushDownFilter.apply_tracked(g_proj_after)?;
    assert!(
        !changed_second,
        "second pass after projection pushdown must report no change"
    );

    // 3. Ineligible projection (volatile expression) must report changed = false.
    let mut g_inelig = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let (scan_id, attr_a, int64_ty) = build_ready_scan(&mut g_inelig)?;
    let col_a = g_inelig.intern_symbol("a")?;
    let col_b = g_inelig.intern_symbol("b")?;
    let attr_b = g_inelig.allocate_attribute_id()?;
    let col_ref = g_inelig.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(attr_a)),
        field: Deferred::Ready(Field::new(col_a, int64_ty, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let one = g_inelig.add_value(Value::Int64(1))?;
    let lit_one = g_inelig.add_literal(
        TypedValue {
            data_type: int64_ty,
            value: Some(one),
        },
        col_a,
        Origin::none(),
    )?;
    let computed = g_inelig.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Add,
            left: col_ref,
            right: lit_one,
        },
        field: Deferred::Ready(Field::new(col_b, int64_ty, false)),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: true,
            fallible: false,
            constant: false,
        }),
        origin: Origin::none(),
    })?;
    let proj_schema = RelationSchema::new(vec![Attribute {
        id: attr_b,
        field: Field::new(col_b, int64_ty, false),
    }]);
    let proj_id = g_inelig.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: scan_id,
            items: vec![SelectItem::Expression {
                expression: computed,
                alias: Some(col_b),
                metadata: None,
            }],
        }),
        schema: Deferred::Ready(proj_schema.clone()),
        origin: Origin::none(),
    })?;
    let pred = make_gt_lit(&mut g_inelig, attr_b, int64_ty, 5)?;
    let filt_id = g_inelig.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: proj_id,
            predicate: pred,
        }),
        schema: Deferred::Ready(proj_schema),
        origin: Origin::none(),
    })?;
    g_inelig.set_relation_root(filt_id)?;
    let (_, changed_inelig) = PushDownFilter.apply_tracked(g_inelig)?;
    assert!(
        !changed_inelig,
        "ineligible computed projection must not report progress"
    );

    Ok(())
}

#[test]
fn test_push_down_filter_through_two_passthrough_projections_and_disabled_rule()
-> Result<(), PlanError> {
    let invalid = || PlanError::InvalidResponse {
        origin: Origin::none(),
    };
    let build_two_proj_graph = |enable_pushdown: bool| -> Result<PlanGraph, PlanError> {
        let mut ctx = PlanContext::default();
        ctx.planning.enable_projection_pruning = false;
        ctx.planning.enable_filter_pushdown = enable_pushdown;
        ctx.planning.max_optimization_rounds = 4;
        let mut graph = PlanGraph::from_empty(ctx, false, Origin::none());
        let table = graph.intern_symbol("items")?;
        let id_col = graph.intern_symbol("id")?;
        let val_col = graph.intern_symbol("val")?;

        let scan_id = graph.add_relation_detached(Relation::new(
            RelationKind::Scan(Scan {
                site: SiteId(0),
                source: Deferred::Pending(SourceSyntax::NamedTable {
                    name: vec![table],
                    options: vec![],
                }),
                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                read: Deferred::pending(),
            }),
            Origin::none(),
        ))?;

        let make_col = |g: &mut PlanGraph, name: SymbolId| {
            g.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: vec![],
                    name,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: None,
                })),
                Origin::none(),
            ))
        };

        let p1_id = make_col(&mut graph, id_col)?;
        let p1_val = make_col(&mut graph, val_col)?;
        let proj1 = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: scan_id,
                items: vec![
                    SelectItem::Expression {
                        expression: p1_id,
                        alias: Some(id_col),
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: p1_val,
                        alias: Some(val_col),
                        metadata: None,
                    },
                ],
            }),
            Origin::none(),
        ))?;

        let p2_id = make_col(&mut graph, id_col)?;
        let p2_val = make_col(&mut graph, val_col)?;
        let proj2 = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: proj1,
                items: vec![
                    SelectItem::Expression {
                        expression: p2_id,
                        alias: Some(id_col),
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: p2_val,
                        alias: Some(val_col),
                        metadata: None,
                    },
                ],
            }),
            Origin::none(),
        ))?;

        let f_id = make_col(&mut graph, id_col)?;
        let int64_ty = graph.add_data_type(DataType::Int64)?;
        let ten_v = graph.add_value(Value::Int64(10))?;
        let ten_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int64_ty,
                value: Some(ten_v),
            }),
            Origin::none(),
        ))?;
        let pred = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::GreaterThan,
                left: f_id,
                right: ten_lit,
            },
            Origin::none(),
        ))?;
        let filt = graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: proj2,
                predicate: pred,
            }),
            Origin::none(),
        ))?;
        graph.set_relation_root(filt)?;
        Ok(graph)
    };

    let run = |enable_pushdown: bool,
               observable: bool|
     -> Result<(PlanGraph, Vec<String>), PlanError> {
        let graph = build_two_proj_graph(enable_pushdown)?;
        let mut progress = if observable {
            start_observable(ScheduleMode::Compile, graph)
        } else {
            start(ScheduleMode::Compile, graph)
        };
        let mut rules = Vec::new();
        loop {
            match progress {
                PlanningProgress::Advanced { state, step } => {
                    rules.push(step.rule);
                    progress = advance(state);
                }
                PlanningProgress::Suspended {
                    state, requests, ..
                } => {
                    let mut responses = Vec::with_capacity(requests.len());
                    for req in requests {
                        let payload = match req.kind {
                            RequestKind::ResolveSource => ResponsePayload::SourceResolved(
                                ResolvedSourcePayload::Table(sample_source_description()?),
                            ),
                            RequestKind::PlanScanRead => {
                                let filter_count = match &req.payload {
                                    RequestPayload::PlanScanRead(r) => r.candidate_indices.len(),
                                    _ => 0,
                                };
                                ResponsePayload::ScanReadPlanned(ScanReadLookupResponse::simple(
                                    vec![FilterPushdownStatus::Unsupported; filter_count],
                                    1,
                                ))
                            }
                            _ => return Err(invalid()),
                        };
                        responses.push(Response {
                            id: req.id,
                            operation_id: req.operation_id,
                            scope: req.scope,
                            kind: req.kind,
                            payload,
                        });
                    }
                    progress = resume(state, responses);
                }
                PlanningProgress::Complete(PlanningOutput::Physical(physical)) => {
                    return Ok((physical.into_graph(), rules));
                }
                PlanningProgress::Failed(err) => return Err(err),
                _ => return Err(invalid()),
            }
        }
    };

    let (pushed_fast, _) = run(true, false)?;
    let (pushed_obs, pushed_rules) = run(true, true)?;
    assert_eq!(pushed_fast, pushed_obs);
    assert!(pushed_rules.iter().any(|r| r == "PushDownFilter"));
    // Root must be Project -> Project -> Filter -> Scan.
    let sail_plan_core::graph::PlanRoot::Relation(root_id) = pushed_fast.root() else {
        return Err(invalid());
    };
    let RelationKind::Project(outer_p) = &pushed_fast.relation(root_id).ok_or_else(invalid)?.kind
    else {
        return Err(invalid());
    };
    let RelationKind::Project(inner_p) = &pushed_fast
        .relation(outer_p.input)
        .ok_or_else(invalid)?
        .kind
    else {
        return Err(invalid());
    };
    let RelationKind::Filter(pushed_f) = &pushed_fast
        .relation(inner_p.input)
        .ok_or_else(invalid)?
        .kind
    else {
        return Err(invalid());
    };
    let filter_child = match &pushed_fast
        .relation(pushed_f.input)
        .ok_or_else(invalid)?
        .kind
    {
        RelationKind::Cooperative(coop) => coop.input,
        _ => pushed_f.input,
    };
    assert!(matches!(
        pushed_fast.relation(filter_child).ok_or_else(invalid)?.kind,
        RelationKind::Scan(_)
    ));

    // When disabled, PushDownFilter must not run or claim progress, and Filter stays at root.
    let (disabled_fast, _) = run(false, false)?;
    let (disabled_obs, disabled_rules) = run(false, true)?;
    assert_eq!(disabled_fast, disabled_obs);
    assert!(!disabled_rules.iter().any(|r| r == "PushDownFilter"));
    let sail_plan_core::graph::PlanRoot::Relation(d_root) = disabled_fast.root() else {
        return Err(invalid());
    };
    assert!(matches!(
        disabled_fast.relation(d_root).ok_or_else(invalid)?.kind,
        RelationKind::Filter(_)
    ));
    Ok(())
}

#[test]
fn test_prepared_subquery_binding_failure_preserves_origin_and_enforces_non_null()
-> Result<(), PlanError> {
    use sail_plan_core::graph::PlanRoot;

    let invalid = || PlanError::InvalidResponse {
        origin: Origin::none(),
    };

    let build_exists_graph = |sub_origin: Origin| -> Result<PlanGraph, PlanError> {
        let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
        let t1 = graph.intern_symbol("items")?;
        let t2 = graph.intern_symbol("items")?;
        let id_sym = graph.intern_symbol("id")?;
        let o_alias = graph.intern_symbol("o")?;
        let i_alias = graph.intern_symbol("i")?;

        let outer_scan = graph.add_relation_detached(Relation::new(
            RelationKind::Scan(Scan {
                site: SiteId(0),
                source: Deferred::Pending(SourceSyntax::NamedTable {
                    name: vec![t1],
                    options: vec![],
                }),
                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                read: Deferred::pending(),
            }),
            Origin::none(),
        ))?;
        let outer = graph.add_relation_detached(Relation::new(
            RelationKind::SubqueryAlias(sail_plan_core::graph::SubqueryAlias {
                input: outer_scan,
                alias: o_alias,
                qualifier: vec![],
                columns: vec![],
            }),
            Origin::none(),
        ))?;

        let inner_scan = graph.add_relation_detached(Relation::new(
            RelationKind::Scan(Scan {
                site: SiteId(1),
                source: Deferred::Pending(SourceSyntax::NamedTable {
                    name: vec![t2],
                    options: vec![],
                }),
                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                read: Deferred::pending(),
            }),
            Origin::none(),
        ))?;
        let inner = graph.add_relation_detached(Relation::new(
            RelationKind::SubqueryAlias(sail_plan_core::graph::SubqueryAlias {
                input: inner_scan,
                alias: i_alias,
                qualifier: vec![],
                columns: vec![],
            }),
            Origin::none(),
        ))?;

        let o_id = graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: vec![o_alias],
                name: id_sym,
                plan_id: None,
                is_metadata_column: false,
                resolved_index: None,
            })),
            sub_origin,
        ))?;
        let i_id = graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: vec![i_alias],
                name: id_sym,
                plan_id: None,
                is_metadata_column: false,
                resolved_index: None,
            })),
            sub_origin,
        ))?;
        let corr_eq = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Equal,
                left: i_id,
                right: o_id,
            },
            sub_origin,
        ))?;
        let inner_filt = graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: inner,
                predicate: corr_eq,
            }),
            sub_origin,
        ))?;
        let i64_ty = graph.add_data_type(DataType::Int64)?;
        let one_v = graph.add_value(Value::Int64(1))?;
        let one_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: i64_ty,
                value: Some(one_v),
            }),
            sub_origin,
        ))?;
        let inner_limited = graph.add_relation_detached(Relation::new(
            RelationKind::Limit(sail_plan_core::graph::Limit {
                input: inner_filt,
                skip: Some(one_lit),
                fetch: None,
                resolved_skip: Some(1),
                resolved_fetch: None,
            }),
            sub_origin,
        ))?;

        // Correlated EXISTS with OFFSET triggers prepared system calls for both
        // `count(Boolean) -> Int64 (non-null)` and `row_number() -> Int32 (non-null)`.
        let exists_expr = graph.add_expression(Expression::new(
            ExpressionKind::Exists {
                subquery: inner_limited,
                negated: false,
            },
            sub_origin,
        ))?;
        let out_id = graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: vec![o_alias],
                name: id_sym,
                plan_id: None,
                is_metadata_column: false,
                resolved_index: None,
            })),
            Origin::none(),
        ))?;
        let matched_sym = graph.intern_symbol("matched")?;
        let proj = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: outer,
                items: vec![
                    SelectItem::Expression {
                        expression: out_id,
                        alias: Some(id_sym),
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: exists_expr,
                        alias: Some(matched_sym),
                        metadata: None,
                    },
                ],
            }),
            Origin::none(),
        ))?;
        graph.set_relation_root(proj)?;
        Ok(graph)
    };

    let make_count_binding = |return_type: DataType, return_nullable: bool| {
        let mut symbols = SymbolTable::new();
        let name = symbols.intern("count")?;
        let prim_name = symbols.intern("builtin.count")?;
        let ret_ty = DataTypeId(1);
        Ok::<_, PlanError>(ExternalFunctionBinding {
            symbols,
            data_types: vec![DataType::Boolean, return_type],
            values: ValueStore::new(),
            key_name: name,
            key_version: 1,
            primitive_name: prim_name,
            primitive_version: 1,
            kind: FunctionKind::Aggregate,
            options: FunctionOptions::pure_total(),
            coercions: vec![None],
            argument_constants: Vec::new(),
            return_field: Field::new(name, ret_ty, return_nullable),
            properties: ExpressionProperties::pure_total(),
            folded_literal: None,
            expansion: None,
        })
    };

    let make_row_number_binding = || {
        let mut symbols = SymbolTable::new();
        let name = symbols.intern("row_number")?;
        let prim_name = symbols.intern("builtin.row_number")?;
        Ok::<_, PlanError>(ExternalFunctionBinding {
            symbols,
            data_types: vec![DataType::Int32],
            values: ValueStore::new(),
            key_name: name,
            key_version: 1,
            primitive_name: prim_name,
            primitive_version: 1,
            kind: FunctionKind::Window,
            options: FunctionOptions::pure_total(),
            coercions: Vec::new(),
            argument_constants: Vec::new(),
            return_field: Field::new(name, DataTypeId(0), false),
            properties: ExpressionProperties::pure_total(),
            folded_literal: None,
            expansion: None,
        })
    };

    let sub_origin = Origin::new(OriginId(77));

    // Helper that drives schedule and supplies `count_binding` / `row_number` when `BindFunction` arrives.
    let run_with_binding = |return_type: DataType, return_nullable: bool| {
        let graph = build_exists_graph(sub_origin)?;
        let mut progress = start_observable(ScheduleMode::Compile, graph);
        let mut saw_bind_fn_origin: Option<Origin> = None;
        let mut saw_rewrite_step = false;
        loop {
            match progress {
                PlanningProgress::Advanced { state, step } => {
                    if step.rule == "RewriteSubqueries" {
                        saw_rewrite_step = true;
                    }
                    progress = advance(state);
                }
                PlanningProgress::Suspended {
                    state, requests, ..
                } => {
                    let mut responses = Vec::with_capacity(requests.len());
                    for req in requests {
                        let payload = match req.kind {
                            RequestKind::ResolveSource => ResponsePayload::SourceResolved(
                                ResolvedSourcePayload::Table(sample_source_description()?),
                            ),
                            RequestKind::BindFunction => {
                                let is_row_number =
                                    if let RequestPayload::BindFunction(ref fn_req) = req.payload {
                                        saw_bind_fn_origin = Some(fn_req.origin);
                                        fn_req.name.last().map(String::as_str) == Some("row_number")
                                    } else {
                                        false
                                    };
                                if is_row_number {
                                    ResponsePayload::FunctionBound(make_row_number_binding()?)
                                } else {
                                    ResponsePayload::FunctionBound(make_count_binding(
                                        return_type.clone(),
                                        return_nullable,
                                    )?)
                                }
                            }
                            RequestKind::PlanScanRead => {
                                let count = match &req.payload {
                                    RequestPayload::PlanScanRead(r) => r.candidate_indices.len(),
                                    _ => 0,
                                };
                                ResponsePayload::ScanReadPlanned(ScanReadLookupResponse::simple(
                                    vec![FilterPushdownStatus::Unsupported; count],
                                    1,
                                ))
                            }
                            _ => return Err(invalid()),
                        };
                        responses.push(Response {
                            id: req.id,
                            operation_id: req.operation_id,
                            scope: req.scope,
                            kind: req.kind,
                            payload,
                        });
                    }
                    progress = resume(state, responses);
                }
                PlanningProgress::Complete(PlanningOutput::Physical(physical)) => {
                    return Ok((
                        Ok(physical.into_graph()),
                        saw_bind_fn_origin,
                        saw_rewrite_step,
                    ));
                }
                PlanningProgress::Failed(err) => {
                    return Ok((Err(err), saw_bind_fn_origin, saw_rewrite_step));
                }
                _ => return Err(invalid()),
            }
        }
    };

    // 1. Nullable `count` binding must be rejected with TypeMismatch preserving `sub_origin` and
    //    without ever exposing a completed `RewriteSubqueries` step.
    let (nullable_res, bind_origin_1, saw_rewrite_1) = run_with_binding(DataType::Int64, true)?;
    assert_eq!(bind_origin_1, Some(sub_origin));
    assert!(
        !saw_rewrite_1,
        "failed binding must not complete RewriteSubqueries"
    );
    match nullable_res {
        Err(PlanError::TypeMismatch { origin }) => assert_eq!(origin, sub_origin),
        other => {
            return Err(PlanError::ConstraintViolation {
                origin: other.err().map_or(Origin::none(), |e| e.origin()),
            });
        }
    }

    // 2. Wrong return type (`Int32` instead of `Int64`) must also fail with preserved `sub_origin`.
    let (wrong_ty_res, bind_origin_2, saw_rewrite_2) = run_with_binding(DataType::Int32, false)?;
    assert_eq!(bind_origin_2, Some(sub_origin));
    assert!(!saw_rewrite_2);
    match wrong_ty_res {
        Err(PlanError::TypeMismatch { origin }) => assert_eq!(origin, sub_origin),
        _ => return Err(invalid()),
    }

    // 3. Valid non-null `Int64` binding succeeds cleanly and specializes the generated call as
    //    non-null `Int64` with zero pending calls remaining.
    let (ok_res, bind_origin_3, saw_rewrite_3) = run_with_binding(DataType::Int64, false)?;
    assert_eq!(bind_origin_3, Some(sub_origin));
    assert!(saw_rewrite_3);
    let final_graph = ok_res?;
    let PlanRoot::Relation(_) = final_graph.root() else {
        return Err(invalid());
    };
    let mut found_bound_count = false;
    for expr in final_graph.expressions() {
        if let ExpressionKind::FunctionCall(fc) = &expr.kind {
            assert!(matches!(fc.function, Deferred::Ready(_)));
            if let Deferred::Ready(field) = &expr.field
                && final_graph.symbols().get(field.name) == Some("__sail_exists_cnt")
            {
                assert_eq!(
                    final_graph.data_type(field.data_type),
                    Some(&DataType::Int64)
                );
                assert!(!field.nullable);
                found_bound_count = true;
            }
        }
    }
    assert!(found_bound_count);
    Ok(())
}

#[test]
fn test_derived_plan_properties_recomputed_after_rewrite() -> Result<(), PlanError> {
    use sail_plan_core::graph::{
        Attribute, AttributeId, Empty, JoinCondition, JoinStrategy, PlanRoot, RelationSchema,
    };
    use sail_plan_core::rule::{Rule, TrackedRule};
    use sail_plan_optimizer::logical::{PushDownFilter, SimplifyPredicates};
    use sail_plan_optimizer::physical::SelectPhysicalStrategies;

    // 1. Expression nullability and constant properties are recomputed when `SimplifyPredicates`
    //    rewrites `false AND nullable_bool` into non-null constant `false`.
    {
        let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
        let b_sym = graph.intern_symbol("flag")?;
        let bool_ty = graph.add_data_type(DataType::Boolean)?;
        let attr_id = AttributeId(0);
        let schema = RelationSchema::new(vec![Attribute {
            id: attr_id,
            field: Field::new(b_sym, bool_ty, true),
        }]);
        let empty = graph.add_relation_detached(Relation {
            kind: RelationKind::Empty(Empty {
                produce_one_row: true,
            }),
            schema: Deferred::Ready(schema.clone()),
            origin: Origin::none(),
        })?;
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
            field: Deferred::Ready(Field::new(b_sym, bool_ty, true)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        })?;
        let false_val = graph.add_value(Value::Boolean(false))?;
        let false_lit = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: bool_ty,
                value: Some(false_val),
            }),
            field: Deferred::Ready(Field::new(b_sym, bool_ty, false)),
            properties: Deferred::Ready(ExpressionProperties {
                constant: true,
                volatile: false,
                fallible: false,
            }),
            origin: Origin::none(),
        })?;
        let and_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: false_lit,
                right: col_expr,
            },
            field: Deferred::Ready(Field::new(b_sym, bool_ty, true)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        })?;
        let filt = graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: empty,
                predicate: and_expr,
            }),
            schema: Deferred::Ready(schema),
            origin: Origin::none(),
        })?;
        graph.set_relation_root(filt)?;

        let (simplified, changed) = SimplifyPredicates.apply_tracked(graph)?;
        assert!(changed);
        let PlanRoot::Relation(root_id) = simplified.root() else {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        };
        let Some(RelationKind::Filter(f)) = simplified.relation(root_id).map(|r| &r.kind) else {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        };
        let expr_node =
            simplified
                .expression(f.predicate)
                .ok_or(PlanError::ConstraintViolation {
                    origin: Origin::none(),
                })?;
        let Deferred::Ready(field) = &expr_node.field else {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        };
        let Deferred::Ready(props) = expr_node.properties else {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        };
        assert!(!field.nullable, "simplified false must be non-null");
        assert!(props.constant, "simplified false must be constant");
    }

    // 2. Physical join strategy is invalidated when `PushDownFilter` pushes an equality predicate
    //    into a `Cross` join carrying stale `JoinStrategy::Cross`, and `SelectPhysicalStrategies`
    //    recomputes `JoinStrategy::Hash` from the rewritten join condition.
    {
        let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
        let id_sym = graph.intern_symbol("id")?;
        let i64_ty = graph.add_data_type(DataType::Int64)?;
        let bool_ty = graph.add_data_type(DataType::Boolean)?;
        let left_attr = Attribute {
            id: AttributeId(0),
            field: Field::new(id_sym, i64_ty, false),
        };
        let right_attr = Attribute {
            id: AttributeId(1),
            field: Field::new(id_sym, i64_ty, false),
        };
        let left_schema = RelationSchema::new(vec![left_attr.clone()]);
        let right_schema = RelationSchema::new(vec![right_attr.clone()]);
        let join_schema = RelationSchema::new(vec![left_attr, right_attr]);

        let left = graph.add_relation_detached(Relation {
            kind: RelationKind::Empty(Empty {
                produce_one_row: true,
            }),
            schema: Deferred::Ready(left_schema),
            origin: Origin::none(),
        })?;
        let right = graph.add_relation_detached(Relation {
            kind: RelationKind::Empty(Empty {
                produce_one_row: true,
            }),
            schema: Deferred::Ready(right_schema),
            origin: Origin::none(),
        })?;
        let join = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left,
                right,
                kind: JoinKind::Cross,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys: vec![],
                    filter: None,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::Ready(JoinStrategy::Cross),
            }),
            schema: Deferred::Ready(join_schema.clone()),
            origin: Origin::none(),
        })?;
        let l_ref = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(AttributeId(0))),
            field: Deferred::Ready(Field::new(id_sym, i64_ty, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        })?;
        let r_ref = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(AttributeId(1))),
            field: Deferred::Ready(Field::new(id_sym, i64_ty, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        })?;
        let eq = graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::Equal,
                left: l_ref,
                right: r_ref,
            },
            field: Deferred::Ready(Field::new(id_sym, bool_ty, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        })?;
        let filt = graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: join,
                predicate: eq,
            }),
            schema: Deferred::Ready(join_schema),
            origin: Origin::none(),
        })?;
        graph.set_relation_root(filt)?;

        let (pushed, changed) = PushDownFilter.apply_tracked(graph)?;
        assert!(changed);
        let PlanRoot::Relation(pushed_root) = pushed.root() else {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        };
        let Some(RelationKind::Join(pushed_join)) = pushed.relation(pushed_root).map(|r| &r.kind)
        else {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        };
        assert!(
            matches!(pushed_join.strategy, Deferred::Pending(_)),
            "stale JoinStrategy::Cross must be invalidated after PushDownFilter changes join"
        );

        let recomputed = SelectPhysicalStrategies.apply(pushed)?;
        let PlanRoot::Relation(final_root) = recomputed.root() else {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        };
        let Some(RelationKind::Join(final_join)) = recomputed.relation(final_root).map(|r| &r.kind)
        else {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        };
        assert!(matches!(
            final_join.strategy,
            Deferred::Ready(JoinStrategy::Hash { .. })
        ));
    }

    Ok(())
}

#[test]
fn test_incremental_replanning_reuses_independent_bindings_across_resumption()
-> Result<(), PlanError> {
    let invalid = || PlanError::InvalidResponse {
        origin: Origin::none(),
    };

    // Build a query with two independent tables (t_a, t_b) joined together and a function call
    // `my_fn(a.id)` on one branch. Suspend once on source resolution, then on function discovery,
    // then on function binding. Verify each independent source and function is requested once
    // and never redundantly re-requested across subsequent resumptions.
    let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let ta = graph.intern_symbol("table_a")?;
    let tb = graph.intern_symbol("table_b")?;
    let a_alias = graph.intern_symbol("a")?;
    let b_alias = graph.intern_symbol("b")?;
    let id_sym = graph.intern_symbol("id")?;
    let fn_sym = graph.intern_symbol("my_inc_fn")?;

    let scan_a = graph.add_relation_detached(Relation::new(
        RelationKind::Scan(Scan {
            site: SiteId(0),
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: vec![ta],
                options: vec![],
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
        }),
        Origin::none(),
    ))?;
    let scan_b = graph.add_relation_detached(Relation::new(
        RelationKind::Scan(Scan {
            site: SiteId(1),
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: vec![tb],
                options: vec![],
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
        }),
        Origin::none(),
    ))?;
    let left = graph.add_relation_detached(Relation::new(
        RelationKind::SubqueryAlias(sail_plan_core::graph::SubqueryAlias {
            input: scan_a,
            alias: a_alias,
            qualifier: vec![],
            columns: vec![],
        }),
        Origin::none(),
    ))?;
    let right = graph.add_relation_detached(Relation::new(
        RelationKind::SubqueryAlias(sail_plan_core::graph::SubqueryAlias {
            input: scan_b,
            alias: b_alias,
            qualifier: vec![],
            columns: vec![],
        }),
        Origin::none(),
    ))?;
    let a_id = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![a_alias],
            name: id_sym,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        Origin::none(),
    ))?;
    let b_id = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![b_alias],
            name: id_sym,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        Origin::none(),
    ))?;
    let eq = graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: a_id,
            right: b_id,
        },
        Origin::none(),
    ))?;
    let join = graph.add_relation_detached(Relation::new(
        RelationKind::Join(Join {
            left,
            right,
            kind: JoinKind::Inner,
            condition: Deferred::Pending(JoinCriteriaSyntax::On(eq)),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        Origin::none(),
    ))?;
    let call_arg = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![a_alias],
            name: id_sym,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        Origin::none(),
    ))?;
    let fn_call = graph.add_named_call(
        vec![fn_sym],
        vec![CallArgument {
            name: None,
            expression: call_arg,
        }],
        false,
        false,
        None,
        None,
        None,
        vec![],
        Origin::none(),
    )?;
    let out_b = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![b_alias],
            name: id_sym,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        Origin::none(),
    ))?;
    let proj = graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: join,
            items: vec![
                SelectItem::Expression {
                    expression: fn_call,
                    alias: None,
                    metadata: None,
                },
                SelectItem::Expression {
                    expression: out_b,
                    alias: None,
                    metadata: None,
                },
            ],
        }),
        Origin::none(),
    ))?;
    graph.set_relation_root(proj)?;

    let mut source_requests = 0usize;
    let mut discovery_requests = 0usize;
    let mut bind_requests = 0usize;
    let mut progress = start(ScheduleMode::Compile, graph);
    loop {
        match progress {
            PlanningProgress::Advanced { state, .. } => progress = advance(state),
            PlanningProgress::Suspended {
                state, requests, ..
            } => {
                let mut responses = Vec::with_capacity(requests.len());
                for req in requests {
                    let payload = match req.kind {
                        RequestKind::ResolveSource => {
                            source_requests += 1;
                            ResponsePayload::SourceResolved(ResolvedSourcePayload::Table(
                                sample_source_description()?,
                            ))
                        }
                        RequestKind::DiscoverFunction => {
                            discovery_requests += 1;
                            ResponsePayload::FunctionDiscovered(
                                sail_plan_engine::runtime::FunctionDiscoveryResponse::from_capabilities(
                                    FunctionInvocationCapabilities {
                                        is_scalar: true,
                                        is_aggregate: false,
                                        is_window: false,
                                        aggregate_as_window: false,
                                        is_generator: false,
                                        is_outer_generator: false,
                                        generator_shape:
                                            sail_plan_core::graph::GeneratorOutputShape::None,
                                        higher_order_signature:
                                            sail_plan_core::graph::HigherOrderSignature::None,
                                        is_volatile: false,
                                        foldable_at_plan_time: false,
                                        produces_map: false,
                                        preserves_child_map_shape: false,
                                        target_handle: None,
                                    },
                                ),
                            )
                        }
                        RequestKind::BindFunction => {
                            bind_requests += 1;
                            let mut symbols = SymbolTable::new();
                            let name = symbols.intern("my_inc_fn")?;
                            let prim = symbols.intern("builtin.my_inc_fn")?;
                            ResponsePayload::FunctionBound(ExternalFunctionBinding {
                                symbols,
                                data_types: vec![DataType::Int64],
                                values: ValueStore::new(),
                                key_name: name,
                                key_version: 1,
                                primitive_name: prim,
                                primitive_version: 1,
                                kind: FunctionKind::Scalar,
                                options: FunctionOptions::pure_total(),
                                coercions: vec![None],
                                argument_constants: Vec::new(),
                                return_field: Field::new(name, DataTypeId(0), false),
                                properties: ExpressionProperties::pure_total(),
                                folded_literal: None,
                                expansion: None,
                            })
                        }
                        RequestKind::PlanScanRead => {
                            let count = match &req.payload {
                                RequestPayload::PlanScanRead(r) => r.candidate_indices.len(),
                                _ => 0,
                            };
                            ResponsePayload::ScanReadPlanned(ScanReadLookupResponse::simple(
                                vec![FilterPushdownStatus::Unsupported; count],
                                1,
                            ))
                        }
                        _ => return Err(invalid()),
                    };
                    responses.push(Response {
                        id: req.id,
                        operation_id: req.operation_id,
                        scope: req.scope,
                        kind: req.kind,
                        payload,
                    });
                }
                progress = resume(state, responses);
            }
            PlanningProgress::Complete(PlanningOutput::Physical(_)) => break,
            PlanningProgress::Failed(e) => return Err(e),
            _ => return Err(invalid()),
        }
    }

    // Two sources resolved once each, one function discovered once and bound once — zero
    // redundant host requests across resumptions.
    assert_eq!(source_requests, 2);
    assert_eq!(discovery_requests, 1);
    assert_eq!(bind_requests, 1);
    Ok(())
}
