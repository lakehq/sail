// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::boundary::{
    check_dispatch_constraints, check_fragment_boundary, check_input_boundary,
};
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::context::PlanContext;
use sail_plan_core::graph::data_type::{Attribute, DataType, Field, RelationSchema, Schema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, ColumnReference, Expression, ExpressionKind, ExpressionProperties, InputSlot,
    SelectItem, UnaryOperator,
};
use sail_plan_core::graph::fragment::FragmentRoot;
use sail_plan_core::graph::id::{InputIndex, RelationId, SiteId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{
    ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode, ExchangeRead, ExchangeWrite,
    Filter, Project, Relation, RelationKind, Scan, ScanRead, SnapshotSelector, SourceSyntax,
    TaskPlacement,
};
use sail_plan_core::graph::resources::{SourceCapabilities, SourceDefinition, SourceKey};
use sail_plan_core::graph::value::{TypedValue, Value};

fn build_bound_scan_filter_project() -> Result<PlanGraph, PlanError> {
    let mut g = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let fmt = g.intern_str("mem")?;
    let ident = g.intern_str("t")?;
    let col_a = g.intern_str("a")?;
    let col_b = g.intern_str("b")?;
    let col_out = g.intern_str("out_b")?;
    let i64_ty = g.add_data_type(DataType::Int64)?;
    let bool_ty = g.add_data_type(DataType::Boolean)?;

    let src_id = g.resources_mut().add_source(SourceDefinition {
        key: SourceKey {
            format: fmt,
            identifier: ident,
        },
        schema: Schema::new(vec![
            Field::new(col_a, i64_ty, true),
            Field::new(col_b, i64_ty, true),
        ]),
        capabilities: SourceCapabilities::batch_default(),
    })?;

    let attr_a = g.allocate_attribute_id()?;
    let attr_b = g.allocate_attribute_id()?;
    let scan_schema = RelationSchema::new(vec![
        Attribute {
            id: attr_a,
            field: Field::new(col_a, i64_ty, true),
        },
        Attribute {
            id: attr_b,
            field: Field::new(col_b, i64_ty, true),
        },
    ]);

    let scan_id = g.append_relation_detached(Relation {
        kind: RelationKind::Scan(Scan {
            site: SiteId(0),
            source: Deferred::Ready(src_id),
            snapshot: Deferred::Ready(None),
            read: Deferred::Ready(ScanRead {
                projection: None,
                pushed_filters: vec![],
                partition_count: 1,
            }),
        }),
        schema: Deferred::Ready(scan_schema.clone()),
        origin: Origin::none(),
    })?;

    // Predicate: `(a > 10) OR (b IS NULL AND false)` (tests SQL 3-valued logic)
    let col_a_expr = g.append_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Bound {
            attribute: attr_a,
            slot: InputSlot {
                input: InputIndex(0),
                position: 0,
            },
        }),
        field: Deferred::Ready(Field::new(col_a, i64_ty, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let v10 = g.add_value(Value::Int64(10))?;
    let lit10 = g.append_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: i64_ty,
            value: Some(v10),
        }),
        field: Deferred::Ready(Field::new(col_a, i64_ty, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin: Origin::none(),
    })?;
    let gt = g.append_expression(Expression {
        kind: ExpressionKind::Binary {
            op: BinaryOperator::Gt,
            left: col_a_expr,
            right: lit10,
        },
        field: Deferred::Ready(Field::new(col_a, bool_ty, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let col_b_expr = g.append_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Bound {
            attribute: attr_b,
            slot: InputSlot {
                input: InputIndex(0),
                position: 1,
            },
        }),
        field: Deferred::Ready(Field::new(col_b, i64_ty, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let is_null_b = g.append_expression(Expression {
        kind: ExpressionKind::Unary {
            op: UnaryOperator::IsNull,
            expr: col_b_expr,
        },
        field: Deferred::Ready(Field::new(col_b, bool_ty, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let vfalse = g.add_value(Value::Boolean(false))?;
    let lit_false = g.append_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: bool_ty,
            value: Some(vfalse),
        }),
        field: Deferred::Ready(Field::new(col_b, bool_ty, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin: Origin::none(),
    })?;
    let and_false = g.append_expression(Expression {
        kind: ExpressionKind::Binary {
            op: BinaryOperator::And,
            left: is_null_b,
            right: lit_false,
        },
        field: Deferred::Ready(Field::new(col_b, bool_ty, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let pred = g.append_expression(Expression {
        kind: ExpressionKind::Binary {
            op: BinaryOperator::Or,
            left: gt,
            right: and_false,
        },
        field: Deferred::Ready(Field::new(col_a, bool_ty, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;

    let filter_id = g.append_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: scan_id,
            predicate: pred,
        }),
        schema: Deferred::Ready(scan_schema),
        origin: Origin::none(),
    })?;

    let out_attr = g.allocate_attribute_id()?;
    let proj_id = g.append_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: filter_id,
            items: vec![SelectItem::Expression {
                expr: col_b_expr,
                alias: Some(col_out),
                metadata: None,
            }],
        }),
        schema: Deferred::Ready(RelationSchema::new(vec![Attribute {
            id: out_attr,
            field: Field::new(col_out, i64_ty, true),
        }])),
        origin: Origin::none(),
    })?;

    g.select_relation_root(proj_id)?;
    g.compact()
}

#[test]
fn test_dispatch_constraints() -> Result<(), PlanError> {
    let graph = build_bound_scan_filter_project()?;
    assert!(graph.validate_storage());
    check_dispatch_constraints(&graph)?;
    Ok(())
}

#[test]
fn test_raw_unresolved_graph_passes_input_boundary_but_fails_dispatch() -> Result<(), PlanError> {
    let mut g = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let tbl = g.intern_str("users")?;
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
    g.select_relation_root(scan_id)?;
    let compacted = g.compact()?;
    check_input_boundary(&compacted)?;
    assert!(check_dispatch_constraints(&compacted).is_err());
    Ok(())
}

#[test]
fn test_fragment_extraction_replaces_exchange_read_with_fragment_input() -> Result<(), PlanError> {
    let mut g = build_bound_scan_filter_project()?;
    let root = match g.root() {
        sail_plan_core::graph::PlanRoot::Relation(rid) => rid,
        sail_plan_core::graph::PlanRoot::Command(_) => {
            return Err(PlanError::InvalidGraph {
                origin: Origin::none(),
            });
        }
    };
    let root_schema = g
        .relation(root)
        .and_then(|r| r.schema.as_ready())
        .cloned()
        .ok_or(PlanError::InvalidStorage {
            origin: Origin::none(),
        })?;

    let write_id = g.append_relation_detached(Relation {
        kind: RelationKind::ExchangeWrite(ExchangeWrite {
            input: root,
            distribution: ExchangeDistribution::Single,
            mode: ExchangeOutputMode::Pipelined,
            placement: TaskPlacement::Driver,
        }),
        schema: Deferred::Ready(root_schema.clone()),
        origin: Origin::none(),
    })?;
    let read_id = g.append_relation_detached(Relation {
        kind: RelationKind::ExchangeRead(ExchangeRead {
            producer: write_id,
            mode: ExchangeInputMode::Forward,
        }),
        schema: Deferred::Ready(root_schema),
        origin: Origin::none(),
    })?;
    g.select_relation_root(read_id)?;
    let g = g.compact()?;
    check_dispatch_constraints(&g)?;

    let fragment = g.extract_fragment(FragmentRoot::Result)?;
    check_fragment_boundary(&fragment)?;
    assert_eq!(fragment.inputs.len(), 1);
    assert!(matches!(
        fragment.graph.relation(RelationId(0)).map(|r| &r.kind),
        Some(RelationKind::FragmentInput(_))
    ));
    Ok(())
}
