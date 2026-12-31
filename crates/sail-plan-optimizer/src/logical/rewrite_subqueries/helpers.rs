// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, AttributeId, BinaryOperator, CallArgument, CastExpression, CastNaming,
    ColumnReference, DataType, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, Filter, FunctionCall, JoinKeyPair, JoinKind, Origin, PlanGraph,
    Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem, SortOrderExpression,
    SymbolId, TypedValue, Value,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationVisitor, WalkControl, rewrite_expression, walk_relations_unique,
};

use crate::logical::helpers::rebuild_analyzed_expression;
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
    let mut i = 0usize;
    while i < src.len() {
        dst.push(src[i].clone());
        i += 1;
    }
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
        if let RelationKind::Filter(filter) = &relation.kind
            && expression_has_outer_ref(graph, filter.predicate)
        {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        if let RelationKind::Join(join) = &relation.kind
            && let Deferred::Ready(cond) = &join.condition
            && let Some(filter_expr) = cond.filter
            && expression_has_outer_ref(graph, filter_expr)
        {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

fn contains_attr_id(list: &[AttributeId], target: AttributeId) -> bool {
    let mut seen = false;
    for &existing in list {
        if existing == target {
            seen = true;
        }
    }
    seen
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

pub(crate) fn collect_resolved_column_attrs_in_schema(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    schema: &RelationSchema,
) -> Vec<AttributeId> {
    let all = collect_resolved_column_attrs(graph, roots);
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < all.len() {
        if schema.find_attribute(all[i]).is_some() {
            out.push(all[i]);
        }
        i += 1;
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
        match expression.kind {
            ExpressionKind::OuterReference { attribute } => graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                field: expression.field,
                properties: expression.properties,
                origin,
            }),
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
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

pub(crate) fn build_join_schema(
    kind: JoinKind,
    left: &RelationSchema,
    right: &RelationSchema,
) -> RelationSchema {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti => right.clone(),
        _ => {
            let left_null = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);
            let right_null = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
            let mut attrs = Vec::with_capacity(left.attributes.len() + right.attributes.len());
            for attr in &left.attributes {
                attrs.push(Attribute {
                    id: attr.id,
                    field: Field {
                        name: attr.field.name,
                        data_type: attr.field.data_type,
                        nullable: attr.field.nullable || left_null,
                        metadata: attr.field.metadata.clone(),
                    },
                });
            }
            for attr in &right.attributes {
                attrs.push(Attribute {
                    id: attr.id,
                    field: Field {
                        name: attr.field.name,
                        data_type: attr.field.data_type,
                        nullable: attr.field.nullable || right_null,
                        metadata: attr.field.metadata.clone(),
                    },
                });
            }
            RelationSchema::new(attrs)
        }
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
