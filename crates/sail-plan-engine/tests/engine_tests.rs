// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::context::PlanContext;
use sail_plan_core::graph::data_type::{DataType, Field, Schema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, ColumnReference, Expression, ExpressionKind, SelectItem, UnresolvedColumn,
};
use sail_plan_core::graph::id::{DataTypeId, SiteId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{
    Filter, Project, Relation, RelationKind, Scan, SnapshotSelector, SourceSyntax,
};
use sail_plan_core::graph::resources::SourceCapabilities;
use sail_plan_core::graph::symbol::SymbolTable;
use sail_plan_core::graph::value::{TypedValue, Value};
use sail_plan_engine::runtime::{
    RequestId, RequestKind, Response, ResponsePayload, ScanReadLookupResponse,
};
use sail_plan_engine::{
    ExternalSourceDescription, FilterPushdownStatus, PlanningOperation, PlanningOutput,
    PlanningStep, resume, start,
};

fn build_sample_query_graph(context: PlanContext) -> Result<PlanGraph, PlanError> {
    let mut graph = PlanGraph::from_empty(context, false, Origin::none());
    let table = graph.intern_symbol("items")?;
    let id_column = graph.intern_symbol("id")?;
    let value_column = graph.intern_symbol("val")?;

    let scan_id = graph.append_relation_detached(Relation::new(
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

    let id_reference = graph.append_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![],
            name: id_column,
            plan_id: None,
            is_metadata_column: false,
        })),
        Origin::none(),
    ))?;
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let ten_value = graph.add_value(Value::Int64(10))?;
    let ten_literal = graph.append_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(ten_value),
        }),
        Origin::none(),
    ))?;
    let predicate = graph.append_expression(Expression::new(
        ExpressionKind::Binary {
            op: BinaryOperator::Gt,
            left: id_reference,
            right: ten_literal,
        },
        Origin::none(),
    ))?;
    let filter_id = graph.append_relation_detached(Relation::new(
        RelationKind::Filter(Filter {
            input: scan_id,
            predicate,
        }),
        Origin::none(),
    ))?;

    let value_reference = graph.append_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![],
            name: value_column,
            plan_id: None,
            is_metadata_column: false,
        })),
        Origin::none(),
    ))?;
    let project_id = graph.append_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: filter_id,
            items: vec![SelectItem::Expression {
                expr: value_reference,
                alias: None,
                metadata: None,
            }],
        }),
        Origin::none(),
    ))?;

    graph.select_relation_root(project_id)?;
    Ok(graph)
}

fn sample_source_description() -> Result<ExternalSourceDescription, PlanError> {
    let mut symbols = SymbolTable::new();
    let key_format = symbols.intern("parquet")?;
    let key_identifier = symbols.intern("items")?;
    let id_column = symbols.intern("id")?;
    let value_column = symbols.intern("val")?;
    let extra_column = symbols.intern("extra")?;
    let types = vec![DataType::Int64, DataType::Utf8];
    Ok(ExternalSourceDescription {
        symbols,
        types,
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
    let step = start(PlanningOperation::Analyze, graph);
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
        payload: ResponsePayload::SourceResolved(sample_source_description()?),
    };
    let step = resume(continuation, vec![response]);
    let PlanningStep::Complete(PlanningOutput::Analyzed(analyzed)) = step else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    assert!(analyzed.graph().validate_storage());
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
        } = start(PlanningOperation::Compile, graph)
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
            payload: ResponsePayload::SourceResolved(sample_source_description()?),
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
    } = start(PlanningOperation::Analyze, graph)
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
        payload: ResponsePayload::SourceResolved(sample_source_description()?),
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
        start(PlanningOperation::Analyze, graph),
        PlanningStep::Failed(PlanError::ResourceLimit { .. })
    ));
    Ok(())
}
