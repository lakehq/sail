// SPDX-License-Identifier: Apache-2.0

use sail_plan_analyzer::analysis::ExternalSourceDescription;
use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{
    BinaryOperator, ColumnReference, DataType, DataTypeId, Deferred, Expression, ExpressionKind,
    Field, Filter, Origin, OriginId, PlanContext, PlanGraph, Project, Relation, RelationKind, Scan,
    Schema, SelectItem, SiteId, SnapshotSelector, SourceCapabilities, SourceSyntax, SymbolTable,
    TypedValue, UnresolvedColumn, Value,
};
use sail_plan_engine::runtime::{
    RequestId, RequestKind, RequestPayload, Response, ResponsePayload, ScanReadLookupResponse,
    ScopeId,
};
use sail_plan_engine::schedule::{PlanningOutput, PlanningStep, ScheduleMode, resume, start};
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
        snapshot_version: None,
        snapshot_row_count_exact: None,
    })
}

#[test]
fn test_analyze_suspends_for_source_only() -> Result<(), PlanError> {
    let graph = build_sample_query_graph(PlanContext::default())?;
    let step = start(ScheduleMode::Analyze, graph);
    let PlanningStep::Suspended {
        continuation,
        requests,
        ..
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
    let step = resume(continuation, vec![response]);
    let PlanningStep::Complete(PlanningOutput::Analyzed(analyzed)) = step else {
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
        let PlanningStep::Suspended {
            continuation,
            requests,
            ..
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
        let PlanningStep::Suspended {
            continuation,
            requests,
            ..
        } = resume(continuation, vec![response])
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
            payload: ResponsePayload::ScanReadPlanned(ScanReadLookupResponse {
                filter_statuses: vec![status],
                partition_count: 1,
            }),
        };
        let PlanningStep::Complete(PlanningOutput::Dispatch(dispatch)) =
            resume(continuation, vec![response])
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let graph = dispatch.graph();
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
fn test_rejects_stale_request_id_and_enforces_budget() -> Result<(), PlanError> {
    // 1. Stale or mismatched RequestId must fail with InvalidResponse.
    let graph = build_sample_query_graph(PlanContext::default())?;
    let PlanningStep::Suspended {
        continuation,
        requests,
        ..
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
        resume(continuation, vec![bad_response]),
        PlanningStep::Failed(PlanError::InvalidResponse { .. })
    ));

    // 2. Exhausted request budget must fail with ResourceLimit.
    let mut context = PlanContext::default();
    context.planning.max_requests = 0;
    let graph = build_sample_query_graph(context)?;
    assert!(matches!(
        start(ScheduleMode::Analyze, graph),
        PlanningStep::Failed(PlanError::ResourceLimit { .. })
    ));
    Ok(())
}

#[test]
fn test_m2_response_validation_preserves_origin_and_rejects_wrong_scope_or_duplicate()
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
        let PlanningStep::Suspended {
            continuation,
            requests,
            ..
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
            resume(continuation, vec![bad]),
            PlanningStep::Failed(PlanError::InvalidResponse {
                origin: Origin {
                    id: Some(OriginId(42))
                }
            })
        ));
    }

    // Duplicate response fails with originating OriginId(42).
    {
        let PlanningStep::Suspended {
            continuation,
            requests,
            ..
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
            resume(continuation, vec![resp.clone(), resp]),
            PlanningStep::Failed(PlanError::InvalidResponse {
                origin: Origin {
                    id: Some(OriginId(42))
                }
            })
        ));
    }

    // Wrong payload kind fails with originating OriginId(42).
    {
        let PlanningStep::Suspended {
            continuation,
            requests,
            ..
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
            payload: ResponsePayload::ScanReadPlanned(ScanReadLookupResponse {
                filter_statuses: vec![],
                partition_count: 1,
            }),
        };
        assert!(matches!(
            resume(continuation, vec![bad]),
            PlanningStep::Failed(PlanError::InvalidResponse {
                origin: Origin {
                    id: Some(OriginId(42))
                }
            })
        ));
    }

    Ok(())
}

#[test]
fn test_m2_scan_pushdown_fragment_with_mixed_exact_inexact_unsupported_statuses()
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
    let id_ref = graph.build_unresolved_column(vec![], id_column, None, false, Origin::none())?;
    let val_ref = graph.build_unresolved_column(vec![], val_column, None, false, Origin::none())?;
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

    let p1 = graph.build_binary(BinaryOperator::GreaterThan, id_ref, lit1, Origin::none())?;
    let p2 = graph.build_binary(BinaryOperator::LessThan, id_ref, lit100, Origin::none())?;
    let p3 = graph.build_binary(BinaryOperator::Equal, val_ref, lit_abc, Origin::none())?;
    let p12 = graph.build_binary(BinaryOperator::And, p1, p2, Origin::none())?;
    let p123 = graph.build_binary(BinaryOperator::And, p12, p3, Origin::none())?;

    let filter_id = graph.add_relation_detached(Relation::new(
        RelationKind::Filter(Filter {
            input: scan_id,
            predicate: p123,
        }),
        Origin::none(),
    ))?;
    graph.set_relation_root(filter_id)?;

    let PlanningStep::Suspended {
        continuation,
        requests,
        ..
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
    let PlanningStep::Suspended {
        continuation,
        requests,
        ..
    } = resume(continuation, vec![source_resp])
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
        payload: ResponsePayload::ScanReadPlanned(ScanReadLookupResponse {
            filter_statuses: vec![
                FilterPushdownStatus::Exact,
                FilterPushdownStatus::Inexact,
                FilterPushdownStatus::Unsupported,
            ],
            partition_count: 2,
        }),
    };
    let PlanningStep::Complete(PlanningOutput::Dispatch(dispatch)) =
        resume(continuation, vec![read_resp])
    else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    check_dispatch_constraints(dispatch.graph())?;
    let pushed_count = dispatch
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
        dispatch
            .graph()
            .relations()
            .iter()
            .any(|rel| matches!(rel.kind, RelationKind::Filter(_)))
    );
    Ok(())
}
