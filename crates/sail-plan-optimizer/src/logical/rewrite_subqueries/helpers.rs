// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, AttributeId, BinaryOperator, CallArgument, CastExpression, CastNaming,
    ColumnReference, DataType, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, Filter, FunctionCall, FunctionId, JoinKeyPair, JoinKind, Origin,
    PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem,
    SortOrderExpression, SymbolId, TypedValue, UnaryOperator, Value,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationVisitor, WalkControl, rewrite_expression, walk_relations_unique,
};

use crate::logical::helpers::rebuild_analyzed_expression;
use crate::logical::rewrite_subqueries::scalar::is_guaranteed_at_most_one_row;
use crate::logical::rewrite_subqueries::{PreparedSubqueryFunctions, SubqueryPreparedCallKind};

#[derive(Clone, Copy)]
pub(crate) struct SubqueryRewriteContext<'a> {
    pub(crate) boolean_type: DataTypeId,
    pub(crate) and_name: SymbolId,
    pub(crate) prepared: &'a PreparedSubqueryFunctions,
    pub(crate) origin: Origin,
}

impl<'a> SubqueryRewriteContext<'a> {
    pub(crate) fn with_origin(self, origin: Origin) -> Self {
        Self {
            boolean_type: self.boolean_type,
            and_name: self.and_name,
            prepared: self.prepared,
            origin,
        }
    }
}

pub(crate) fn expressions_contain_subquery(graph: &PlanGraph, roots: &[ExpressionId]) -> bool {
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            match expr.kind {
                ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. } => return true,
                _ => expr.push_children(&mut stack),
            }
        }
    }
    false
}

pub(crate) fn sort_orders_contain_subquery(
    graph: &PlanGraph,
    orders: &[SortOrderExpression],
) -> bool {
    let mut i = 0usize;
    while i < orders.len() {
        if expressions_contain_subquery(graph, &[orders[i].expression]) {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn remap_subquery_relation(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}

pub(crate) fn project_subquery_equi_keys(
    graph: &mut PlanGraph,
    subquery: RelationId,
    equi_keys: &[JoinKeyPair],
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Vec<JoinKeyPair>)> {
    let mut items = Vec::with_capacity(equi_keys.len());
    let mut attrs = Vec::with_capacity(equi_keys.len());
    let mut projected_keys = Vec::with_capacity(equi_keys.len());
    for pair in equi_keys {
        let (item, attr, projected_key) = project_subquery_equi_key(graph, *pair, origin)?;
        items.push(item);
        attrs.push(attr);
        projected_keys.push(projected_key);
    }
    let proj_schema = RelationSchema::new(attrs);
    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: subquery,
            items,
        }),
        schema: Deferred::Ready(proj_schema.clone()),
        origin,
    })?;
    Ok((proj, proj_schema, projected_keys))
}

fn project_subquery_equi_key(
    graph: &mut PlanGraph,
    pair: JoinKeyPair,
    origin: Origin,
) -> PlanResult<(SelectItem, Attribute, JoinKeyPair)> {
    let (right_field, right_props) =
        graph.require_expression_field_and_properties(pair.right, origin)?;
    let right_field = right_field.clone();
    let attr_id = graph.allocate_attribute_id()?;
    let attr = Attribute {
        id: attr_id,
        field: right_field.clone(),
    };
    let item = SelectItem::Expression {
        expression: pair.right,
        alias: Some(right_field.name),
        metadata: None,
    };
    let projected_right = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
        field: Deferred::Ready(right_field),
        properties: Deferred::Ready(right_props),
        origin,
    })?;
    let projected_key = JoinKeyPair {
        left: pair.left,
        right: projected_right,
        null_safe: pair.null_safe,
    };
    Ok((item, attr, projected_key))
}

pub(crate) fn append_passthrough_select_items(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    origin: Origin,
    items: &mut Vec<SelectItem>,
    attrs: &mut Vec<Attribute>,
) -> PlanResult<()> {
    for attr in attributes {
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(attr.field.name),
            metadata: None,
        });
        attrs.push(attr.clone());
    }
    Ok(())
}

pub(crate) fn append_attrs_to_vec(dst: &mut Vec<Attribute>, src: &[Attribute]) {
    sail_plan_core::graph::remap::append_cloned(dst, src);
}

pub(crate) fn append_tail_schema_attrs(
    current_schema: &RelationSchema,
    old_schema: &RelationSchema,
    tail_count: usize,
) -> RelationSchema {
    let old_total = old_schema.attributes.len();
    #[expect(clippy::implicit_saturating_sub)]
    let tail_start = if old_total >= tail_count {
        old_total - tail_count
    } else {
        0
    };
    let mut attrs = current_schema.attributes.clone();
    let mut i = tail_start;
    while i < old_total {
        attrs.push(old_schema.attributes[i].clone());
        i += 1;
    }
    RelationSchema::new(attrs)
}

pub(crate) fn append_tail_attributes(out: &mut Vec<Attribute>, src: &[Attribute], start: usize) {
    let mut i = start;
    while i < src.len() {
        out.push(src[i].clone());
        i += 1;
    }
}

pub(crate) fn append_grouping_col_exprs(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    origin: Origin,
    grouping: &mut Vec<ExpressionId>,
    agg_attrs: &mut Vec<Attribute>,
) -> PlanResult<()> {
    for attr in attributes {
        let col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        grouping.push(col);
        agg_attrs.push(attr.clone());
    }
    Ok(())
}

pub(crate) fn relation_contains_outer_ref(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visitor = RelationContainsOuterRefVisitor { found: false };
    let _ = walk_relations_unique(graph, &[root], &mut visitor);
    visitor.found
}

struct RelationContainsOuterRefVisitor {
    found: bool,
}

impl RelationVisitor for RelationContainsOuterRefVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: RelationId,
        relation: &Relation,
    ) -> PlanResult<WalkControl> {
        let found = match &relation.kind {
            RelationKind::Filter(filter) => expression_has_outer_ref(graph, filter.predicate),
            RelationKind::Join(join) => match &join.condition {
                Deferred::Ready(cond) => match cond.filter {
                    Some(filter_expr) => expression_has_outer_ref(graph, filter_expr),
                    None => false,
                },
                Deferred::Pending(_) => false,
            },
            _ => false,
        };
        if found {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

fn contains_attr_id(list: &[AttributeId], target: AttributeId) -> bool {
    sail_plan_core::graph::remap::slice_contains(list, &target)
}

pub(crate) fn collect_resolved_column_attrs(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<AttributeId> {
    let mut out = Vec::new();
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind
            && !contains_attr_id(out.as_slice(), attr_id)
        {
            out.push(attr_id);
        }
        expr.push_children(&mut stack);
    }
    out
}

pub(crate) fn expr_uses_only_schema(
    graph: &PlanGraph,
    root: ExpressionId,
    schema: &RelationSchema,
) -> bool {
    let mut stack = vec![root];
    let mut saw_col = false;
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind {
            saw_col = true;
            if schema.find_attribute(attr_id).is_none() {
                return false;
            }
        }
        expr.push_children(&mut stack);
    }
    saw_col
}

pub(crate) fn expression_has_outer_ref(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            if matches!(expr.kind, ExpressionKind::OuterReference { .. }) {
                return true;
            }
            expr.push_children(&mut stack);
        }
    }
    false
}

pub(crate) fn convert_outer_refs_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(convert_outer_refs(graph, id)?);
    }
    Ok(out)
}

fn convert_outer_refs(graph: &mut PlanGraph, root: ExpressionId) -> PlanResult<ExpressionId> {
    let mut rewriter = OuterRefToColumnRewriter;
    rewrite_expression(graph, root, false, &mut rewriter)
}

struct OuterRefToColumnRewriter;

impl ExpressionRewriter for OuterRefToColumnRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if let Some(attribute) = expression.kind.as_outer_reference() {
            return graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                field: expression.field,
                properties: expression.properties,
                origin,
            });
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

pub(crate) fn combine_optional_filters(
    graph: &mut PlanGraph,
    a: Option<ExpressionId>,
    b: Option<ExpressionId>,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match (a, b) {
        (None, None) => Ok(None),
        (Some(x), None) | (None, Some(x)) => Ok(Some(x)),
        (Some(x), Some(y)) => {
            let expr = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::And,
                    left: x,
                    right: y,
                },
                field: Deferred::Ready(Field::new(and_name, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            Ok(Some(expr))
        }
    }
}

fn append_join_side_attributes(
    out: &mut Vec<Attribute>,
    schema: &RelationSchema,
    make_nullable: bool,
) {
    for attr in &schema.attributes {
        out.push(Attribute {
            id: attr.id,
            field: Field {
                name: attr.field.name,
                data_type: attr.field.data_type,
                nullable: attr.field.nullable || make_nullable,
                metadata: attr.field.metadata.clone(),
            },
        });
    }
}

fn concat_join_attributes(
    kind: JoinKind,
    left: &RelationSchema,
    right: &RelationSchema,
) -> RelationSchema {
    let left_null = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);
    let right_null = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
    let mut attrs = Vec::with_capacity(left.attributes.len() + right.attributes.len());
    append_join_side_attributes(&mut attrs, left, left_null);
    append_join_side_attributes(&mut attrs, right, right_null);
    RelationSchema::new(attrs)
}

pub(crate) fn build_join_schema(
    kind: JoinKind,
    left: &RelationSchema,
    right: &RelationSchema,
) -> RelationSchema {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti => right.clone(),
        _ => concat_join_attributes(kind, left, right),
    }
}

pub(crate) fn wrap_false_filter(
    graph: &mut PlanGraph,
    input: RelationId,
    schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let false_sym = graph.intern_symbol("__sail_false")?;
    let false_val = graph.add_value(Value::Boolean(false))?;
    let false_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(false_val),
        }),
        field: Deferred::Ready(Field::new(false_sym, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input,
            predicate: false_lit,
        }),
        schema: Deferred::Ready(schema.clone()),
        origin,
    })
}

pub(crate) fn project_to_attributes(
    graph: &mut PlanGraph,
    input: RelationId,
    attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut items = Vec::with_capacity(attrs.len());
    let mut out_attrs = Vec::with_capacity(attrs.len());
    append_passthrough_select_items(graph, attrs, origin, &mut items, &mut out_attrs)?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(RelationSchema::new(out_attrs)),
        origin,
    })
}

pub(crate) fn add_prepared_system_call(
    graph: &mut PlanGraph,
    ctx: SubqueryRewriteContext<'_>,
    kind: SubqueryPreparedCallKind,
    arguments: Vec<CallArgument>,
    field_name: SymbolId,
    expected_return_type: &DataType,
    expected_nullable: bool,
) -> PlanResult<(ExpressionId, DataTypeId, bool)> {
    let origin = ctx.origin;
    let Some(entry) = ctx.prepared.find(kind) else {
        return Err(PlanError::ConstraintViolation { origin });
    };
    let imported = graph.import_external_function_binding(&entry.binding, origin)?;
    let actual_return_type = graph.data_type(imported.return_field.data_type);
    if actual_return_type != Some(expected_return_type) {
        return Err(PlanError::TypeMismatch { origin });
    }
    if !expected_nullable && imported.return_field.nullable {
        return Err(PlanError::TypeMismatch { origin });
    }
    let coerced_arguments =
        apply_prepared_argument_coercions(graph, arguments, imported.coercions.as_slice(), origin)?;
    let site = graph.allocate_site_id()?;
    let return_type = imported.return_field.data_type;
    let return_nullable = imported.return_field.nullable;
    let expr_id = graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(FunctionCall {
            site,
            function: Deferred::Ready(imported.function_id),
            arguments: coerced_arguments,
            argument_constants: imported.argument_constants,
            argument_metadata: Vec::new(),
            is_distinct: false,
            ignore_nulls: None,
            filter: None,
            order_by: Vec::new(),
        }),
        field: Deferred::Ready(Field::new(field_name, return_type, return_nullable)),
        properties: Deferred::Ready(imported.properties),
        origin,
    })?;
    Ok((expr_id, return_type, return_nullable))
}

fn read_prepared_arg_meta(
    graph: &PlanGraph,
    arg_expr: ExpressionId,
    default_name: SymbolId,
) -> (SymbolId, bool, ExpressionProperties) {
    match graph.expression(arg_expr) {
        Some(expr) => {
            let (name, nullable) = match &expr.field {
                Deferred::Ready(f) => (f.name, f.nullable),
                Deferred::Pending(_) => (default_name, true),
            };
            let props = match expr.properties {
                Deferred::Ready(p) => p,
                Deferred::Pending(_) => ExpressionProperties::pure_total(),
            };
            (name, nullable, props)
        }
        None => (default_name, true, ExpressionProperties::pure_total()),
    }
}

fn coerce_prepared_argument(
    graph: &mut PlanGraph,
    arg_expr: ExpressionId,
    target_type: Option<DataTypeId>,
    default_name: SymbolId,
    ansi: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match target_type {
        Some(target_type) => {
            let (arg_name_sym, arg_nullable, arg_props) =
                read_prepared_arg_meta(graph, arg_expr, default_name);
            graph.add_expression(Expression {
                kind: ExpressionKind::Cast(CastExpression {
                    expression: arg_expr,
                    target_type,
                    is_try: false,
                    naming: CastNaming::Cast,
                }),
                field: Deferred::Ready(Field::new(arg_name_sym, target_type, arg_nullable)),
                properties: Deferred::Ready(ExpressionProperties {
                    volatile: arg_props.volatile,
                    fallible: arg_props.fallible || ansi,
                    constant: arg_props.constant,
                }),
                origin,
            })
        }
        None => Ok(arg_expr),
    }
}

fn apply_prepared_argument_coercions(
    graph: &mut PlanGraph,
    arguments: Vec<CallArgument>,
    coercions: &[Option<DataTypeId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    if coercions.is_empty() {
        return Ok(arguments);
    }
    let default_name = graph.intern_symbol("cast")?;
    let ansi = graph.context().semantic.ansi_mode;
    let mut out = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let arg_name = arguments[i].name;
        let arg_expr = arguments[i].expression;
        let target_type = if i < coercions.len() {
            coercions[i]
        } else {
            None
        };
        let coerced_expr =
            coerce_prepared_argument(graph, arg_expr, target_type, default_name, ansi, origin)?;
        out.push(CallArgument {
            name: arg_name,
            expression: coerced_expr,
        });
        i += 1;
    }
    Ok(out)
}

pub(crate) fn build_left_mark_check_expr(
    graph: &mut PlanGraph,
    mark_attr: Attribute,
    negated: bool,
    boolean_type: DataTypeId,
    nullable: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mark_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(mark_attr.id)),
        field: Deferred::Ready(mark_attr.field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let check_name = graph.intern_symbol("exists")?;
    let check_expr = if negated {
        graph.add_expression(Expression {
            kind: ExpressionKind::Unary {
                operator: UnaryOperator::Not,
                expression: mark_col,
            },
            field: Deferred::Ready(Field::new(check_name, boolean_type, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?
    } else {
        mark_col
    };
    if nullable {
        graph.add_expression(Expression {
            kind: ExpressionKind::Cast(CastExpression {
                expression: check_expr,
                target_type: boolean_type,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            field: Deferred::Ready(Field::new(check_name, boolean_type, true)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })
    } else {
        Ok(check_expr)
    }
}

struct RelationContainsAnyOuterRefVisitor {
    found: bool,
}

impl RelationVisitor for RelationContainsAnyOuterRefVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: RelationId,
        rel: &Relation,
    ) -> PlanResult<WalkControl> {
        let mut exprs = Vec::new();
        rel.kind.push_root_expressions(&mut exprs);
        let mut i = 0usize;
        while i < exprs.len() {
            if expression_has_outer_ref(graph, exprs[i]) {
                self.found = true;
                return Ok(WalkControl::Stop);
            }
            i += 1;
        }
        Ok(WalkControl::Continue)
    }
}

pub(crate) fn relation_contains_any_outer_ref(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visitor = RelationContainsAnyOuterRefVisitor { found: false };
    let _ = walk_relations_unique(graph, &[root], &mut visitor);
    visitor.found
}

pub(crate) fn relation_schema_len(graph: &PlanGraph, id: RelationId) -> usize {
    let Some(r) = graph.relation(id) else {
        return 0;
    };
    match &r.schema {
        Deferred::Ready(s) => s.attributes.len(),
        Deferred::Pending(_) => 0,
    }
}

fn is_input_file_metadata_fn_id(graph: &PlanGraph, fn_id: FunctionId) -> bool {
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    let Some(prim) = graph.symbols().get(def.primitive.name) else {
        return false;
    };
    matches!(
        prim,
        "spark.scalar.input_file_name"
            | "spark.scalar.input_file_block_start"
            | "spark.scalar.input_file_block_length"
    )
}

fn collect_input_file_calls_in_exprs(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<(FunctionId, ExpressionId, Field, Origin)> {
    let mut stack: Vec<ExpressionId> = Vec::new();
    let mut i = 0usize;
    while i < roots.len() {
        stack.push(roots[i]);
        i += 1;
    }
    let mut found: Vec<(FunctionId, ExpressionId, Field, Origin)> = Vec::new();
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(64);
    while let Some(eid) = stack.pop() {
        steps += 1;
        if steps > limit {
            break;
        }
        let Some(expr) = graph.expression(eid) else {
            continue;
        };
        if let ExpressionKind::FunctionCall(call) = &expr.kind
            && call.arguments.is_empty()
            && let Deferred::Ready(fn_id) = call.function
            && is_input_file_metadata_fn_id(graph, fn_id)
            && let Deferred::Ready(field) = &expr.field
        {
            let mut already = false;
            let mut j = 0usize;
            while j < found.len() {
                if found[j].0.0 == fn_id.0 {
                    already = true;
                }
                j += 1;
            }
            if !already {
                found.push((fn_id, eid, field.clone(), expr.origin));
            }
        } else {
            expr.push_children(&mut stack);
        }
    }
    found
}

struct InputFileStageRewriter {
    staged: Vec<(FunctionId, AttributeId)>,
}

impl InputFileStageRewriter {
    fn find_staged_attr(&self, fn_id: FunctionId) -> Option<AttributeId> {
        let mut i = 0usize;
        while i < self.staged.len() {
            if self.staged[i].0.0 == fn_id.0 {
                return Some(self.staged[i].1);
            }
            i += 1;
        }
        None
    }
}

impl ExpressionRewriter for InputFileStageRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expr: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        if let ExpressionKind::FunctionCall(call) = &expr.kind
            && call.arguments.is_empty()
            && let Deferred::Ready(fn_id) = call.function
            && let Some(attr_id) = self.find_staged_attr(fn_id)
        {
            return graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                field: expr.field,
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: expr.origin,
            });
        }
        rebuild_analyzed_expression(graph, expr, mapped)
    }
}

fn append_staged_input_file_items(
    graph: &mut PlanGraph,
    found: &[(FunctionId, ExpressionId, Field, Origin)],
    proj_items: &mut Vec<SelectItem>,
    out_attrs: &mut Vec<Attribute>,
) -> PlanResult<Vec<(FunctionId, AttributeId)>> {
    let mut staged = Vec::with_capacity(found.len());
    let mut k = 0usize;
    while k < found.len() {
        let (fn_id, call_expr_id, ref field, _call_origin) = found[k];
        let col_sym = graph.intern_symbol("__sail_staged_input_file")?;
        let mut staged_field = field.clone();
        staged_field.name = col_sym;
        let attr_id = graph.allocate_attribute_id()?;
        proj_items.push(SelectItem::Expression {
            expression: call_expr_id,
            alias: Some(col_sym),
            metadata: Some(staged_field.metadata.clone()),
        });
        out_attrs.push(Attribute {
            id: attr_id,
            field: staged_field,
        });
        staged.push((fn_id, attr_id));
        k += 1;
    }
    Ok(staged)
}

fn build_staged_input_file_project(
    graph: &mut PlanGraph,
    current: RelationId,
    found: &[(FunctionId, ExpressionId, Field, Origin)],
    origin: Origin,
) -> PlanResult<(RelationId, Vec<(FunctionId, AttributeId)>)> {
    let input_schema = graph.require_relation_schema(current, origin)?.clone();
    let mut proj_items = Vec::with_capacity(input_schema.attributes.len() + found.len());
    let mut out_attrs = Vec::with_capacity(input_schema.attributes.len() + found.len());
    append_passthrough_select_items(
        graph,
        input_schema.attributes.as_slice(),
        origin,
        &mut proj_items,
        &mut out_attrs,
    )?;
    let staged = append_staged_input_file_items(graph, found, &mut proj_items, &mut out_attrs)?;
    let staged_rel = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: current,
            items: proj_items,
        }),
        schema: Deferred::Ready(RelationSchema {
            attributes: out_attrs,
            metadata: input_schema.metadata,
        }),
        origin,
    })?;
    Ok((staged_rel, staged))
}

pub(crate) fn stage_input_file_metadata_in_items(
    graph: &mut PlanGraph,
    current: RelationId,
    items: Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut exprs: Vec<ExpressionId> = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression { expression, .. } = &items[i] {
            exprs.push(*expression);
        }
        i += 1;
    }
    let found = collect_input_file_calls_in_exprs(graph, exprs.as_slice());
    if found.is_empty() {
        return Ok((current, items));
    }
    let (staged_rel, staged) =
        build_staged_input_file_project(graph, current, found.as_slice(), origin)?;
    let mut rewriter = InputFileStageRewriter { staged };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let rewritten = rewrite_expression(graph, expression, false, &mut rewriter)?;
                out.push(SelectItem::Expression {
                    expression: rewritten,
                    alias,
                    metadata,
                });
            }
            other => out.push(other),
        }
    }
    Ok((staged_rel, out))
}

pub(crate) fn stage_input_file_metadata_in_exprs(
    graph: &mut PlanGraph,
    current: RelationId,
    exprs: &[ExpressionId],
    origin: Origin,
) -> PlanResult<(RelationId, Vec<ExpressionId>)> {
    let found = collect_input_file_calls_in_exprs(graph, exprs);
    if found.is_empty() {
        return Ok((current, exprs.to_vec()));
    }
    let (staged_rel, staged) =
        build_staged_input_file_project(graph, current, found.as_slice(), origin)?;
    let mut rewriter = InputFileStageRewriter { staged };
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        let rewritten = rewrite_expression(graph, exprs[i], false, &mut rewriter)?;
        out.push(rewritten);
        i += 1;
    }
    Ok((staged_rel, out))
}

fn is_expr_field_nullable(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(f) = graph.expression_field(expr_id) else {
        return true;
    };
    f.nullable
}

pub(crate) fn all_equi_keys_non_nullable(graph: &PlanGraph, equi_keys: &[JoinKeyPair]) -> bool {
    let mut i = 0usize;
    while i < equi_keys.len() {
        let pair = &equi_keys[i];
        let left_nullable = is_expr_field_nullable(graph, pair.left);
        let right_nullable = is_expr_field_nullable(graph, pair.right);
        if left_nullable || right_nullable {
            return false;
        }
        i += 1;
    }
    true
}

fn is_expr_non_null_literal_or_cast(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let mut cur = expr_id;
    let mut steps = 0usize;
    while steps < 8 {
        steps += 1;
        let Some(expr) = graph.expression(cur) else {
            return false;
        };
        match &expr.kind {
            ExpressionKind::Literal(tv) => return tv.value.is_some(),
            ExpressionKind::Cast(cast) if !cast.is_try => cur = cast.expression,
            _ => return false,
        }
    }
    false
}

pub(crate) fn is_expr_null_literal_or_null_cast(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let mut cur = expr_id;
    let mut steps = 0usize;
    while steps < 8 {
        steps += 1;
        let Some(expr) = graph.expression(cur) else {
            return false;
        };
        match &expr.kind {
            ExpressionKind::Literal(tv) => return tv.value.is_none(),
            ExpressionKind::Cast(cast) => cur = cast.expression,
            _ => return false,
        }
    }
    false
}

pub(crate) fn is_opt_expr_none(opt: Option<ExpressionId>) -> bool {
    opt.is_none()
}

pub(crate) fn reproducible_seeded_random_seed_index_for_replay(
    graph: &PlanGraph,
    call: &FunctionCall,
) -> Option<usize> {
    let Deferred::Ready(fn_id) = call.function else {
        return None;
    };
    let def = graph.resources().function(fn_id)?;
    let name = graph.symbols().get(def.primitive.name)?;
    let (seed_idx, null_uses_entropy) = match name {
        "spark.scalar.rand" | "spark.scalar.random" | "spark.scalar.randn"
            if call.arguments.len() == 1 =>
        {
            (0usize, false)
        }
        "spark.scalar.uuid" if call.arguments.len() == 1 => (0usize, true),
        "spark.scalar.shuffle" if call.arguments.len() == 2 => (1usize, true),
        _ => return None,
    };
    let seed_expr_id = call.arguments[seed_idx].expression;
    let seed_expr = graph.expression(seed_expr_id)?;
    let Deferred::Ready(seed_props) = seed_expr.properties else {
        return None;
    };
    if seed_props.volatile {
        return None;
    }
    if null_uses_entropy {
        if is_expr_null_literal_or_null_cast(graph, seed_expr_id) {
            return None;
        }
        if !is_expr_non_null_literal_or_cast(graph, seed_expr_id)
            && let Deferred::Ready(ref field) = seed_expr.field
            && field.nullable
        {
            return None;
        }
    }
    Some(seed_idx)
}

fn push_non_seed_call_args(call: &FunctionCall, seed_idx: usize, stack: &mut Vec<ExpressionId>) {
    let mut i = 0usize;
    while i < call.arguments.len() {
        if i != seed_idx {
            stack.push(call.arguments[i].expression);
        }
        i += 1;
    }
}

pub(crate) fn expr_contains_non_reproducible_volatile(
    graph: &PlanGraph,
    root: ExpressionId,
) -> bool {
    let mut stack = vec![root];
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(64);
    while let Some(id) = stack.pop() {
        steps += 1;
        if steps > limit {
            return true;
        }
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if let Deferred::Ready(props) = expr.properties
            && !props.volatile
        {
            continue;
        }
        if let ExpressionKind::FunctionCall(call) = &expr.kind {
            if let Some(seed_idx) = reproducible_seeded_random_seed_index_for_replay(graph, call) {
                push_non_seed_call_args(call, seed_idx, &mut stack);
                continue;
            }
            if let Deferred::Ready(fn_id) = call.function
                && let Some(def) = graph.resources().function(fn_id)
                && !def.options.deterministic
            {
                return true;
            }
        }
        expr.push_children(&mut stack);
    }
    false
}

fn any_expr_non_reproducible_volatile(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    let mut e_i = 0usize;
    while e_i < exprs.len() {
        if expr_contains_non_reproducible_volatile(graph, exprs[e_i]) {
            return true;
        }
        e_i += 1;
    }
    false
}

pub(crate) fn relation_contains_volatile_expr(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visited = vec![false; graph.relations().len()];
    let mut stack = vec![root];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        let mut exprs = Vec::new();
        rel.kind.push_root_expressions(&mut exprs);
        if any_expr_non_reproducible_volatile(graph, exprs.as_slice()) {
            return true;
        }
        if matches!(
            rel.kind,
            RelationKind::MonotonicId(_) | RelationKind::SparkPartitionId(_)
        ) {
            return true;
        }
        if let RelationKind::Join(join) = &rel.kind
            && matches!(join.kind, JoinKind::Cross | JoinKind::LeftOuter)
            && is_guaranteed_at_most_one_row(graph, join.right, 16)
        {
            stack.push(join.left);
            continue;
        }
        rel.kind.push_inputs(&mut stack);
    }
    false
}
