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
use sail_plan_core::graph::id::SiteId;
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
    let mut g = PlanGraph::from_empty(context, false, Origin::none());
    let tbl = g.intern_str("items")?;
    let col_id = g.intern_str("id")?;
    let col_val = g.intern_str("val")?;

    let scan_id = g.append_relation_detached(Relation::new(
        RelationKind::Scan(Scan {
            site: SiteId(0),
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: vec![tbl],
                options: vec![],
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
        }),
        Origin::none(),
    ))?;

    let id_ref = g.append_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![],
            name: col_id,
            plan_id: None,
            is_metadata_column: false,
        })),
        Origin::none(),
    ))?;
    let i64_ty = g.add_data_type(DataType::Int64)?;
    let v10 = g.add_value(Value::Int64(10))?;
    let lit10 = g.append_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: i64_ty,
            value: Some(v10),
        }),
        Origin::none(),
    ))?;
    let pred = g.append_expression(Expression::new(
        ExpressionKind::Binary {
            op: BinaryOperator::Gt,
            left: id_ref,
            right: lit10,
        },
        Origin::none(),
    ))?;
    let filter_id = g.append_relation_detached(Relation::new(
        RelationKind::Filter(Filter {
            input: scan_id,
            predicate: pred,
        }),
        Origin::none(),
    ))?;

    let val_ref = g.append_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![],
            name: col_val,
            plan_id: None,
            is_metadata_column: false,
        })),
        Origin::none(),
    ))?;
    let proj_id = g.append_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: filter_id,
            items: vec![SelectItem::Expression {
                expr: val_ref,
                alias: None,
                metadata: None,
            }],
        }),
        Origin::none(),
    ))?;

    g.select_relation_root(proj_id)?;
    Ok(g)
}

fn sample_source_description() -> Result<ExternalSourceDescription, PlanError> {
    let mut symbols = SymbolTable::new();
    let key_format = symbols.intern_str("parquet")?;
    let key_identifier = symbols.intern_str("items")?;
    let col_id = symbols.intern_str("id")?;
    let col_val = symbols.intern_str("val")?;
    let col_extra = symbols.intern_str("extra")?;
    let types = vec![DataType::Int64, DataType::Utf8];
    Ok(ExternalSourceDescription {
        symbols,
        types,
        key_format,
        key_identifier,
        schema: Schema::new(vec![
            Field::new(col_id, sail_plan_core::graph::id::DataTypeId(0), true),
            Field::new(col_val, sail_plan_core::graph::id::DataTypeId(1), true),
            Field::new(col_extra, sail_plan_core::graph::id::DataTypeId(1), true),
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

    let resp = Response {
        id: requests[0].id,
        operation_id: requests[0].operation_id,
        scope: requests[0].scope,
        kind: requests[0].kind,
        payload: ResponsePayload::SourceResolved(sample_source_description()?),
    };
    let step2 = resume(continuation, vec![resp]);
    let PlanningStep::Complete(PlanningOutput::Analyzed(analyzed)) = step2 else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    assert!(analyzed.graph().validate_storage());
    Ok(())
}

#[test]
fn test_compile_inexact_vs_exact_pushdown_and_projection_pruning() -> Result<(), PlanError> {
    for (status, expect_filter_node, expected_scan_proj) in [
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
        let resp1 = Response {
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
        } = resume(continuation, vec![resp1])
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].kind, RequestKind::PlanScanRead);
        let resp2 = Response {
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
            resume(continuation, vec![resp2])
        else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let g = dispatch.graph();
        check_dispatch_constraints(g)?;
        let has_filter = g
            .relations()
            .iter()
            .any(|r| matches!(r.kind, RelationKind::Filter(_)));
        assert_eq!(has_filter, expect_filter_node);
        let scan_proj = g.relations().iter().find_map(|r| match &r.kind {
            RelationKind::Scan(s) => s.read.as_ready().map(|rd| rd.projection.clone()),
            _ => None,
        });
        assert_eq!(scan_proj, Some(expected_scan_proj));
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
    let bad_resp = Response {
        id: RequestId(requests[0].id.0 + 999),
        operation_id: requests[0].operation_id,
        scope: requests[0].scope,
        kind: requests[0].kind,
        payload: ResponsePayload::SourceResolved(sample_source_description()?),
    };
    assert!(matches!(
        resume(continuation, vec![bad_resp]),
        PlanningStep::Failed(PlanError::InvalidResponse { .. })
    ));

    // 2. Exhausted request budget must fail with ResourceLimit.
    let mut ctx = PlanContext::default();
    ctx.planning.max_requests = 0;
    let graph = build_sample_query_graph(ctx)?;
    assert!(matches!(
        start(PlanningOperation::Analyze, graph),
        PlanningStep::Failed(PlanError::ResourceLimit { .. })
    ));
    Ok(())
}
