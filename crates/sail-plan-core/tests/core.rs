// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::boundary::{
    check_dispatch_constraints, check_fragment_boundary, check_input_boundary,
};
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{
    Attribute, BinaryOperator, CallArgument, ColumnReference, DataType, Deferred,
    ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode, ExchangeRead, ExchangeWrite,
    Expression, ExpressionKind, ExpressionProperties, Field, Filter, FragmentRoot, FunctionCall,
    FunctionDefinition, FunctionKey, FunctionKind, FunctionOptions, FunctionPrimitiveKey,
    InputIndex, InputSlot, Origin, OriginId, PlanContext, PlanGraph, PlanRoot, Project, Relation,
    RelationId, RelationKind, RelationSchema, Scan, ScanRead, Schema, SelectItem, SiteId,
    SnapshotSelector, SortOrderExpression, SourceCapabilities, SourceDefinition, SourceKey,
    SourceSyntax, TaskPlacement, TypedValue, UnaryOperator, Value, expression_is_safe_to_share,
    expressions_equal_bound, expressions_equal_syntax,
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

    graph.set_relation_root(project_id)?;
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
    graph.set_relation_root(scan_id)?;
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
    graph.set_relation_root(read_id)?;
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

#[test]
fn test_expression_fragment_extract_validate_and_import_with_argument_substitution()
-> Result<(), PlanError> {
    // Source graph: build `(arg0 + 42)` where `arg0` is an ArgumentSlot(0) and `42` is a constant.
    let mut src = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
    let _noise_sym = src.intern_symbol("unrelated_symbol")?;
    let int64_ty = src.add_data_type(DataType::Int64)?;
    let slot_name = src.intern_symbol("x")?;
    let const_name = src.intern_symbol("c")?;
    let add_name = src.intern_symbol("add")?;
    let param_field = Field::new(slot_name, int64_ty, false);

    let slot_expr = src.add_argument_slot(0, param_field.clone(), Origin::new(OriginId(10)))?;
    let val_42 = src.add_value(Value::Int64(42))?;
    let lit_42 = src.add_literal(
        TypedValue {
            data_type: int64_ty,
            value: Some(val_42),
        },
        const_name,
        Origin::new(OriginId(11)),
    )?;
    let add_expr = src.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Add,
            left: slot_expr,
            right: lit_42,
        },
        field: Deferred::Ready(Field::new(add_name, int64_ty, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: Origin::new(OriginId(12)),
    })?;

    let fragment = src.extract_expression_fragment(&[add_expr], None, vec![param_field])?;
    fragment.validate()?;
    assert_eq!(fragment.roots.len(), 1);
    assert_eq!(fragment.parameters.len(), 1);
    // Unbound ArgumentSlot fragments cannot be turned into an eval graph directly.
    assert!(matches!(
        fragment.to_eval_graph(),
        Err(PlanError::InvalidFragment { .. })
    ));

    // Destination graph has conflicting local symbol/type/value IDs.
    let mut dst = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
    let _dst_sym0 = dst.intern_symbol("dst_first")?;
    let _dst_str_ty = dst.add_data_type(DataType::Utf8)?;
    let dst_int_ty = dst.add_data_type(DataType::Int64)?;
    let dst_col_name = dst.intern_symbol("col_a")?;
    let dst_attr = dst.allocate_attribute_id()?;
    let col_expr = dst.add_column(
        ColumnReference::Resolved(dst_attr),
        Deferred::Ready(Field::new(dst_col_name, dst_int_ty, false)),
        Deferred::Ready(ExpressionProperties::pure_total()),
        Origin::new(OriginId(99)),
    )?;

    let imported_roots =
        dst.import_expression_fragment(&fragment, &[col_expr], Some(Origin::new(OriginId(77))))?;
    assert_eq!(imported_roots.len(), 1);
    let imported_expr = dst
        .expression(imported_roots[0])
        .ok_or(PlanError::InvalidStorage {
            origin: Origin::none(),
        })?;
    assert_eq!(imported_expr.origin, Origin::new(OriginId(77)));
    let ExpressionKind::Binary {
        operator: BinaryOperator::Add,
        left,
        right,
    } = imported_expr.kind
    else {
        return Err(PlanError::InvalidGraph {
            origin: Origin::none(),
        });
    };
    assert_eq!(left, col_expr);
    let right_expr = dst.expression(right).ok_or(PlanError::InvalidStorage {
        origin: Origin::none(),
    })?;
    let ExpressionKind::Literal(tv) = right_expr.kind else {
        return Err(PlanError::InvalidGraph {
            origin: Origin::none(),
        });
    };
    assert_eq!(tv.data_type, dst_int_ty);
    let value_id = tv.value.ok_or(PlanError::InvalidStorage {
        origin: Origin::none(),
    })?;
    assert_eq!(dst.value(value_id), Some(&Value::Int64(42)));

    // Closed fragment with input_schema validates and converts to eval_graph, while a missing
    // input_schema rejects resolved column references as an incomplete fragment.
    let schema = RelationSchema::new(vec![Attribute {
        id: dst_attr,
        field: Field::new(dst_col_name, dst_int_ty, false),
    }]);
    let closed_fragment =
        dst.extract_expression_fragment(&[imported_roots[0]], Some(schema), Vec::new())?;
    let eval_graph = closed_fragment.to_eval_graph()?;
    assert!(eval_graph.is_valid_storage());

    let incomplete_err = dst.extract_expression_fragment(&[imported_roots[0]], None, Vec::new());
    assert!(matches!(
        incomplete_err,
        Err(PlanError::InvalidFragment { .. })
    ));

    // Reject importing with wrong argument binding arity.
    assert!(matches!(
        dst.import_expression_fragment(&fragment, &[], None),
        Err(PlanError::InvalidFragment { .. })
    ));

    // Reject subquery inside an expression fragment.
    let sub_rel = dst.add_relation_detached(Relation::new(
        RelationKind::Empty(sail_plan_core::graph::Empty {
            produce_one_row: true,
        }),
        Origin::none(),
    ))?;
    let scalar_sub = dst.add_expression(Expression::new(
        ExpressionKind::ScalarSubquery { subquery: sub_rel },
        Origin::new(OriginId(55)),
    ))?;
    assert!(matches!(
        dst.extract_expression_fragment(&[scalar_sub], None, Vec::new()),
        Err(PlanError::InvalidFragment {
            origin: Origin {
                id: Some(OriginId(55))
            }
        })
    ));

    Ok(())
}

#[test]
fn test_expression_comparison_modifiers_and_sharing_safety() -> Result<(), PlanError> {
    let mut graph = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
    let int64_ty = graph.add_data_type(DataType::Int64)?;
    let bool_ty = graph.add_data_type(DataType::Boolean)?;
    let col_sym = graph.intern_symbol("x")?;
    let fn_sym = graph.intern_symbol("agg_fn")?;
    let prim_sym = graph.intern_symbol("spark.agg.agg_fn")?;
    let alias_a = graph.intern_symbol("a")?;
    let alias_b = graph.intern_symbol("b")?;
    let attr = graph.allocate_attribute_id()?;

    let col = graph.add_column(
        ColumnReference::Resolved(attr),
        Deferred::Ready(Field::new(col_sym, int64_ty, true)),
        Deferred::Ready(ExpressionProperties::pure_total()),
        Origin::none(),
    )?;
    let true_val = graph.add_value(Value::Boolean(true))?;
    let filter_expr = graph.add_literal(
        TypedValue {
            data_type: bool_ty,
            value: Some(true_val),
        },
        col_sym,
        Origin::none(),
    )?;

    let fn_id = graph.resources_mut().add_function(FunctionDefinition {
        key: FunctionKey {
            name: fn_sym,
            version: 1,
        },
        primitive: FunctionPrimitiveKey {
            name: prim_sym,
            version: 1,
        },
        kind: FunctionKind::Aggregate,
        options: FunctionOptions::pure_total(),
    })?;

    let base_call = graph.add_bound_call(
        fn_id,
        vec![CallArgument {
            name: Some(alias_a),
            expression: col,
        }],
        false,
        None,
        None,
        vec![],
        Field::new(fn_sym, int64_ty, true),
        ExpressionProperties::pure_total(),
        Origin::none(),
    )?;
    let same_call = graph.add_bound_call(
        fn_id,
        vec![CallArgument {
            name: Some(alias_a),
            expression: col,
        }],
        false,
        None,
        None,
        vec![],
        Field::new(fn_sym, int64_ty, true),
        ExpressionProperties::pure_total(),
        Origin::none(),
    )?;
    let distinct_call = graph.add_bound_call(
        fn_id,
        vec![CallArgument {
            name: Some(alias_a),
            expression: col,
        }],
        true,
        None,
        None,
        vec![],
        Field::new(fn_sym, int64_ty, true),
        ExpressionProperties::pure_total(),
        Origin::none(),
    )?;
    let ignore_nulls_call = graph.add_bound_call(
        fn_id,
        vec![CallArgument {
            name: Some(alias_a),
            expression: col,
        }],
        false,
        Some(true),
        None,
        vec![],
        Field::new(fn_sym, int64_ty, true),
        ExpressionProperties::pure_total(),
        Origin::none(),
    )?;
    let filtered_call = graph.add_bound_call(
        fn_id,
        vec![CallArgument {
            name: Some(alias_a),
            expression: col,
        }],
        false,
        None,
        Some(filter_expr),
        vec![],
        Field::new(fn_sym, int64_ty, true),
        ExpressionProperties::pure_total(),
        Origin::none(),
    )?;
    let ordered_call = graph.add_bound_call(
        fn_id,
        vec![CallArgument {
            name: Some(alias_a),
            expression: col,
        }],
        false,
        None,
        None,
        vec![SortOrderExpression {
            expression: col,
            ascending: true,
            nulls_first: true,
            explicit_direction: true,
            explicit_nulls: true,
        }],
        Field::new(fn_sym, int64_ty, true),
        ExpressionProperties::pure_total(),
        Origin::none(),
    )?;
    let diff_alias_call = graph.add_bound_call(
        fn_id,
        vec![CallArgument {
            name: Some(alias_b),
            expression: col,
        }],
        false,
        None,
        None,
        vec![],
        Field::new(fn_sym, int64_ty, true),
        ExpressionProperties::pure_total(),
        Origin::none(),
    )?;

    assert!(expressions_equal_bound(&graph, base_call, same_call));
    assert!(!expressions_equal_bound(&graph, base_call, distinct_call));
    assert!(!expressions_equal_bound(
        &graph,
        base_call,
        ignore_nulls_call
    ));
    assert!(!expressions_equal_bound(&graph, base_call, filtered_call));
    assert!(!expressions_equal_bound(&graph, base_call, ordered_call));
    assert!(!expressions_equal_bound(&graph, base_call, diff_alias_call));

    // Inline UDF calls with identical display name but distinct inline_id must NOT compare equal.
    let inline_1 = graph.add_inline_call(
        fn_sym,
        1,
        false,
        vec![CallArgument {
            name: None,
            expression: col,
        }],
        false,
        Origin::none(),
    )?;
    let inline_2 = graph.add_inline_call(
        fn_sym,
        2,
        false,
        vec![CallArgument {
            name: None,
            expression: col,
        }],
        false,
        Origin::none(),
    )?;
    assert!(!expressions_equal_syntax(&graph, inline_1, inline_2, false));

    // Evaluation sharing must reject volatile or fallible calls.
    assert!(expression_is_safe_to_share(&graph, base_call));
    let volatile_call = graph.add_bound_call(
        fn_id,
        vec![CallArgument {
            name: None,
            expression: col,
        }],
        false,
        None,
        None,
        vec![],
        Field::new(fn_sym, int64_ty, true),
        ExpressionProperties {
            volatile: true,
            fallible: false,
            constant: false,
        },
        Origin::none(),
    )?;
    assert!(!expression_is_safe_to_share(&graph, volatile_call));
    let _ = FunctionCall {
        site: SiteId(0),
        function: Deferred::Ready(fn_id),
        arguments: vec![],
        argument_constants: vec![],
        is_distinct: false,
        ignore_nulls: None,
        filter: None,
        order_by: vec![],
    };
    Ok(())
}

#[test]
fn test_dictionary_data_type_compact_table_and_fragment_roundtrip() -> Result<(), PlanError> {
    let mut graph = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
    // Seed several unrelated types first so the dictionary key/value IDs are non-zero.
    let _pad0 = graph.add_data_type(DataType::Boolean)?;
    let _pad1 = graph.add_data_type(DataType::Int8)?;
    let _pad2 = graph.add_data_type(DataType::Int16)?;
    let _pad3 = graph.add_data_type(DataType::Int32)?;
    let key_ty = graph.add_data_type(DataType::Int64)?;
    let val_ty = graph.add_data_type(DataType::Utf8)?;
    let dict_ty = graph.add_data_type(DataType::Dictionary {
        key: key_ty,
        value: val_ty,
    })?;
    let col_sym = graph.intern_symbol("k")?;
    let field = Field::new(col_sym, dict_ty, true);

    let mut builder = sail_plan_core::graph::CompactTableBuilder::new(
        graph.data_types().len(),
        graph.values().len(),
    );
    let copied = builder.copy_field(graph.symbols(), graph.data_types(), &field)?;
    let (_syms, types, _vals) = builder.into_parts();
    assert_eq!(types.len(), 3);
    let DataType::Dictionary { key, value } = types[copied.data_type.0 as usize] else {
        return Err(PlanError::InvalidGraph {
            origin: Origin::none(),
        });
    };
    assert!(key.0 < copied.data_type.0);
    assert!(value.0 < copied.data_type.0);
    assert_eq!(types[key.0 as usize], DataType::Int64);
    assert_eq!(types[value.0 as usize], DataType::Utf8);

    // Also verify ExpressionFragment extract + validate + import round-trip for Dictionary.
    let slot = graph.add_argument_slot(0, field.clone(), Origin::none())?;
    let frag = graph.extract_expression_fragment(&[slot], None, vec![field])?;
    frag.validate()?;

    let mut dst = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
    let dst_key = dst.add_data_type(DataType::Int64)?;
    let dst_val = dst.add_data_type(DataType::Utf8)?;
    let dst_dict = dst.add_data_type(DataType::Dictionary {
        key: dst_key,
        value: dst_val,
    })?;
    let dst_sym = dst.intern_symbol("k")?;
    let dst_attr = dst.allocate_attribute_id()?;
    let col = dst.add_column(
        ColumnReference::Resolved(dst_attr),
        Deferred::Ready(Field::new(dst_sym, dst_dict, true)),
        Deferred::Ready(ExpressionProperties::pure_total()),
        Origin::none(),
    )?;
    let roots = dst.import_expression_fragment(&frag, &[col], None)?;
    assert_eq!(roots, vec![col]);
    Ok(())
}

#[test]
fn test_shared_expression_walker_diamond_dag_linear_visits_and_early_stop() -> Result<(), PlanError>
{
    use sail_plan_core::rewrite::{
        ExpressionVisitor, WalkControl, collect_referenced_attributes, walk_expression_unique,
    };

    let build_diamond_with_trailing_attr = |depth: usize| -> Result<
        (
            PlanGraph,
            sail_plan_core::graph::ExpressionId,
            sail_plan_core::graph::AttributeId,
            sail_plan_core::graph::AttributeId,
        ),
        PlanError,
    > {
        let mut graph = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
        let int64_ty = graph.add_data_type(DataType::Int64)?;
        let sym_a = graph.intern_symbol("a")?;
        let sym_b = graph.intern_symbol("b")?;
        let attr_a = graph.allocate_attribute_id()?;
        let attr_b = graph.allocate_attribute_id()?;

        let mut node = graph.add_column(
            ColumnReference::Resolved(attr_a),
            Deferred::Ready(Field::new(sym_a, int64_ty, false)),
            Deferred::Ready(ExpressionProperties::pure_total()),
            Origin::none(),
        )?;
        // Each level references the previous node twice, creating 2^depth paths over depth+1 nodes.
        for _ in 0..depth {
            node = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::Add,
                    left: node,
                    right: node,
                },
                field: Deferred::Ready(Field::new(sym_a, int64_ty, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: Origin::none(),
            })?;
        }
        // Attach a trailing branch after the diamond referencing `attr_b`.
        let trailing = graph.add_column(
            ColumnReference::Resolved(attr_b),
            Deferred::Ready(Field::new(sym_b, int64_ty, false)),
            Deferred::Ready(ExpressionProperties::pure_total()),
            Origin::none(),
        )?;
        let root = graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::Add,
                left: node,
                right: trailing,
            },
            field: Deferred::Ready(Field::new(sym_a, int64_ty, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        })?;
        Ok((graph, root, attr_a, attr_b))
    };

    struct CountAndFindAttr {
        target: sail_plan_core::graph::AttributeId,
        visits: usize,
        found: bool,
    }

    impl ExpressionVisitor for CountAndFindAttr {
        fn visit(
            &mut self,
            _graph: &PlanGraph,
            _id: sail_plan_core::graph::ExpressionId,
            expression: &Expression,
        ) -> Result<WalkControl, PlanError> {
            self.visits += 1;
            if let ExpressionKind::Column(ColumnReference::Resolved(attr)) = expression.kind
                && attr == self.target
            {
                self.found = true;
                return Ok(WalkControl::Stop);
            }
            Ok(WalkControl::Continue)
        }
    }

    // Even at depth 24 (16M+ tree paths), unique walking visits each node once and reaches `attr_b`.
    let (g12, root12, attr_a12, attr_b12) = build_diamond_with_trailing_attr(12)?;
    let (g24, root24, attr_a24, attr_b24) = build_diamond_with_trailing_attr(24)?;

    let mut v12 = CountAndFindAttr {
        target: attr_b12,
        visits: 0,
        found: false,
    };
    let stopped12 = walk_expression_unique(&g12, root12, &mut v12)?;
    assert!(stopped12 && v12.found);
    assert_eq!(v12.visits, 12 + 3);

    let mut v24 = CountAndFindAttr {
        target: attr_b24,
        visits: 0,
        found: false,
    };
    let stopped24 = walk_expression_unique(&g24, root24, &mut v24)?;
    assert!(stopped24 && v24.found);
    assert_eq!(v24.visits, 24 + 3);

    // `collect_referenced_attributes` must observe both `attr_a` and the trailing `attr_b`.
    let attrs = collect_referenced_attributes(&g24, root24)?;
    assert_eq!(attrs, vec![attr_a24, attr_b24]);
    let _ = attr_a12;

    Ok(())
}

#[test]
fn test_command_effects_merge_predicate_scope_and_physical_requirements() -> Result<(), PlanError> {
    use sail_plan_core::graph::{
        Assignment, ColumnPath, Command, CommandEffects, CommandKind, CommandPhysicalRequirements,
        Merge, MergeActionKind, MergeClause, MergeClauseKind, ObjectName, Relation, RelationKind,
        SchemaBinding, ScopeInput, TargetRelation, WriteCommand, WriteDistribution,
        WritePublication, WriteSortRequirement,
    };

    // Independent CommandEffects set operations.
    let read_only = CommandEffects::read_only();
    assert!(read_only.is_read_only());
    let combined = CommandEffects::session_only().union(CommandEffects::data_only());
    assert!(!combined.is_read_only());
    assert!(combined.contains(CommandEffects::session_only()));
    assert!(combined.contains(CommandEffects::data_only()));
    assert!(!combined.contains(CommandEffects::catalog_only()));

    // Merge predicates stay bound to the original target relation even when `target_schema_binding`
    // is set for evolved update assignment expressions.
    let mut graph = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
    let int_ty = graph.add_data_type(DataType::Int64)?;
    let t_sym = graph.intern_symbol("target_tbl")?;
    let col_sym = graph.intern_symbol("id")?;
    let target_rel = graph.add_relation_detached(Relation::new(
        RelationKind::Empty(sail_plan_core::graph::Empty {
            produce_one_row: true,
        }),
        Origin::none(),
    ))?;
    let source_rel = graph.add_relation_detached(Relation::new(
        RelationKind::Empty(sail_plan_core::graph::Empty {
            produce_one_row: true,
        }),
        Origin::none(),
    ))?;
    let val_true = graph.add_value(Value::Boolean(true))?;
    let bool_ty = graph.add_data_type(DataType::Boolean)?;
    let on_expr = graph.add_literal(
        TypedValue {
            data_type: bool_ty,
            value: Some(val_true),
        },
        col_sym,
        Origin::none(),
    )?;
    let matched_cond = graph.add_literal(
        TypedValue {
            data_type: bool_ty,
            value: Some(val_true),
        },
        col_sym,
        Origin::none(),
    )?;
    let set_val = graph.add_literal(
        TypedValue {
            data_type: int_ty,
            value: None,
        },
        col_sym,
        Origin::none(),
    )?;
    let nmbs_cond = graph.add_literal(
        TypedValue {
            data_type: bool_ty,
            value: Some(val_true),
        },
        col_sym,
        Origin::none(),
    )?;
    let merge = Merge {
        target: TargetRelation {
            name: ObjectName::new(vec![t_sym]),
            relation: target_rel,
            alias: None,
        },
        source: source_rel,
        source_alias: None,
        condition: on_expr,
        condition_source: None,
        clauses: vec![
            MergeClause {
                kind: MergeClauseKind::Matched,
                condition: Some(matched_cond),
                condition_source: None,
                action: MergeActionKind::UpdateSet(vec![Assignment {
                    column: ColumnPath::new(vec![col_sym]),
                    value: set_val,
                }]),
            },
            MergeClause {
                kind: MergeClauseKind::NotMatchedBySource,
                condition: Some(nmbs_cond),
                condition_source: None,
                action: MergeActionKind::Delete,
            },
        ],
        schema_evolution: true,
        target_schema_binding: Some(0),
    };
    // Under schema evolution (`target_schema_binding = Some(0)`), Merge ON/WHEN predicates and
    // assignments all resolve against the evolved target read schema binding.
    let mut scoped = Vec::new();
    merge.push_scoped_expressions(&mut scoped);
    assert_eq!(scoped.len(), 4);
    let evolved_target = ScopeInput::Schema {
        index: 0,
        alias: None,
    };
    assert_eq!(
        scoped[0].scope.inputs,
        vec![evolved_target, ScopeInput::Relation(source_rel)]
    );
    assert_eq!(
        scoped[1].scope.inputs,
        vec![evolved_target, ScopeInput::Relation(source_rel)]
    );
    assert_eq!(
        scoped[2].scope.inputs,
        vec![evolved_target, ScopeInput::Relation(source_rel)]
    );
    assert_eq!(scoped[3].scope.inputs, vec![evolved_target]);

    // CommandPhysicalRequirements validation and extract_command_subgraph compaction.
    let mut cmd = Command::new(
        CommandKind::Write(WriteCommand::Merge(merge)),
        Origin::none(),
    );
    cmd.schema_bindings.push(SchemaBinding {
        schema: RelationSchema::new(Vec::new()),
        qualifier: None,
        plan_id: None,
    });
    cmd.physical_requirements = CommandPhysicalRequirements {
        required_ordering: vec![WriteSortRequirement {
            column: col_sym,
            descending: false,
            nulls_first: true,
        }],
        required_distribution: WriteDistribution::HashPartitioned(vec![col_sym]),
        publication: WritePublication::Atomic,
        extra_effects: CommandEffects::external_only(),
    };
    let cmd_id = graph.add_command(cmd)?;
    graph.set_command_root(cmd_id)?;
    assert!(graph.is_valid_storage());
    let sub = graph.extract_command_subgraph(cmd_id)?;
    assert!(sub.is_valid_storage());
    assert_eq!(sub.commands().len(), 1);
    assert_eq!(
        sub.commands()[0].physical_requirements.publication,
        WritePublication::Atomic
    );
    Ok(())
}
