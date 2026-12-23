// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::boundary::{
    check_dispatch_constraints, check_fragment_boundary, check_input_boundary,
};
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{
    Attribute, BinaryOperator, ColumnReference, DataType, Deferred, ExchangeDistribution,
    ExchangeInputMode, ExchangeOutputMode, ExchangeRead, ExchangeWrite, Expression, ExpressionKind,
    ExpressionProperties, Field, Filter, FragmentRoot, InputIndex, InputSlot, Origin, PlanContext,
    PlanGraph, PlanRoot, Project, Relation, RelationId, RelationKind, RelationSchema, Scan,
    ScanRead, Schema, SelectItem, SiteId, SnapshotSelector, SourceCapabilities, SourceDefinition,
    SourceKey, SourceSyntax, TaskPlacement, TypedValue, UnaryOperator, Value,
};

fn build_bound_scan_filter_project() -> Result<PlanGraph, PlanError> {
    let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let format = graph.intern_symbol("memory")?;
    let identifier = graph.intern_symbol("table")?;
    let column_a = graph.intern_symbol("a")?;
    let column_b = graph.intern_symbol("b")?;
    let output_column = graph.intern_symbol("out_b")?;
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let boolean_type = graph.add_data_type(DataType::Boolean)?;

    let source_id = graph.resources_mut().add_source(SourceDefinition {
        key: SourceKey { format, identifier },
        schema: Schema::new(vec![
            Field::new(column_a, int64_type, true),
            Field::new(column_b, int64_type, true),
        ]),
        capabilities: SourceCapabilities::batch_default(),
    })?;

    let attribute_a = graph.allocate_attribute_id()?;
    let attribute_b = graph.allocate_attribute_id()?;
    let scan_schema = RelationSchema::new(vec![
        Attribute {
            id: attribute_a,
            field: Field::new(column_a, int64_type, true),
        },
        Attribute {
            id: attribute_b,
            field: Field::new(column_b, int64_type, true),
        },
    ]);

    let scan_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Scan(Scan {
            site: SiteId(0),
            source: Deferred::Ready(source_id),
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

    // Predicate: `(a > 10) OR (b IS NULL AND false)` (tests SQL 3-valued logic).
    let column_a_expression = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Bound {
            attribute: attribute_a,
            slot: InputSlot {
                input: InputIndex(0),
                position: 0,
            },
        }),
        field: Deferred::Ready(Field::new(column_a, int64_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let ten_value = graph.add_value(Value::Int64(10))?;
    let ten_literal = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(ten_value),
        }),
        field: Deferred::Ready(Field::new(column_a, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin: Origin::none(),
    })?;
    let greater_than = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: column_a_expression,
            right: ten_literal,
        },
        field: Deferred::Ready(Field::new(column_a, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let column_b_expression = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Bound {
            attribute: attribute_b,
            slot: InputSlot {
                input: InputIndex(0),
                position: 1,
            },
        }),
        field: Deferred::Ready(Field::new(column_b, int64_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let is_null_b = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNull,
            expression: column_b_expression,
        },
        field: Deferred::Ready(Field::new(column_b, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let false_value = graph.add_value(Value::Boolean(false))?;
    let false_literal = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(false_value),
        }),
        field: Deferred::Ready(Field::new(column_b, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin: Origin::none(),
    })?;
    let and_false = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left: is_null_b,
            right: false_literal,
        },
        field: Deferred::Ready(Field::new(column_b, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;
    let predicate = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left: greater_than,
            right: and_false,
        },
        field: Deferred::Ready(Field::new(column_a, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::none(),
    })?;

    let filter_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: scan_id,
            predicate,
        }),
        schema: Deferred::Ready(scan_schema),
        origin: Origin::none(),
    })?;

    let output_attribute = graph.allocate_attribute_id()?;
    let project_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: filter_id,
            items: vec![SelectItem::Expression {
                expression: column_b_expression,
                alias: Some(output_column),
                metadata: None,
            }],
        }),
        schema: Deferred::Ready(RelationSchema::new(vec![Attribute {
            id: output_attribute,
            field: Field::new(output_column, int64_type, true),
        }])),
        origin: Origin::none(),
    })?;

    graph.select_relation_root(project_id)?;
    graph.compact()
}

#[test]
fn test_dispatch_constraints() -> Result<(), PlanError> {
    let graph = build_bound_scan_filter_project()?;
    assert!(graph.is_valid_storage());
    check_dispatch_constraints(&graph)?;
    Ok(())
}

#[test]
fn test_raw_unresolved_graph_passes_input_boundary_but_fails_dispatch() -> Result<(), PlanError> {
    let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let table = graph.intern_symbol("users")?;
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
    graph.select_relation_root(scan_id)?;
    let graph = graph.compact()?;
    check_input_boundary(&graph)?;
    assert!(check_dispatch_constraints(&graph).is_err());
    Ok(())
}

#[test]
fn test_fragment_extraction_replaces_exchange_read_with_fragment_input() -> Result<(), PlanError> {
    let mut graph = build_bound_scan_filter_project()?;
    let root = match graph.root() {
        PlanRoot::Relation(relation_id) => relation_id,
        PlanRoot::Command(_) => {
            return Err(PlanError::InvalidGraph {
                origin: Origin::none(),
            });
        }
    };
    let root_schema = graph
        .relation_schema(root)
        .cloned()
        .ok_or(PlanError::InvalidStorage {
            origin: Origin::none(),
        })?;

    let write_id = graph.add_relation_detached(Relation {
        kind: RelationKind::ExchangeWrite(ExchangeWrite {
            input: root,
            distribution: ExchangeDistribution::Single,
            mode: ExchangeOutputMode::Pipelined,
            placement: TaskPlacement::Driver,
        }),
        schema: Deferred::Ready(root_schema.clone()),
        origin: Origin::none(),
    })?;
    let read_id = graph.add_relation_detached(Relation {
        kind: RelationKind::ExchangeRead(ExchangeRead {
            producer: write_id,
            mode: ExchangeInputMode::Forward,
        }),
        schema: Deferred::Ready(root_schema),
        origin: Origin::none(),
    })?;
    graph.select_relation_root(read_id)?;
    let graph = graph.compact()?;
    check_dispatch_constraints(&graph)?;

    let fragment = graph.extract_fragment(FragmentRoot::Result)?;
    check_fragment_boundary(&fragment)?;
    assert_eq!(fragment.inputs.len(), 1);
    assert!(matches!(
        fragment
            .graph
            .relation(RelationId(0))
            .map(|relation| &relation.kind),
        Some(RelationKind::FragmentInput(_))
    ));
    Ok(())
}
