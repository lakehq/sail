// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, BinaryOperator, CallArgument, ColumnReference, DataType,
    DataTypeId, Deferred, Distinct, Expression, ExpressionId, ExpressionKind, ExpressionProperties,
    Field, Filter, GroupingSetExpression, Join, JoinCondition, JoinKeyPair, JoinKind, Origin,
    PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem, TypedValue,
    Value,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, combine_conjuncts, rewrite_expression,
    split_conjuncts, walk_expressions_unique,
};

use crate::logical::helpers::rebuild_analyzed_expression;
use crate::logical::rewrite_subqueries::SubqueryPreparedCallKind;
use crate::logical::rewrite_subqueries::filter::{
    FoundCorrSite, OuterFilterWrapper, agg_grouping_set_clone, flatten_agg_grouping,
    rebuild_agg_wrapper_with_corr, rebuild_outer_filter_wrappers, split_inner_outer_conjuncts,
    strip_outer_filter, unwrap_subquery_to_filter,
};
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, add_prepared_system_call, append_passthrough_select_items,
    build_join_schema, expression_has_outer_ref, relation_contains_outer_ref,
};
use crate::logical::rewrite_subqueries::join::split_join_equi_keys;
use crate::logical::rewrite_subqueries::lateral::select_items_contain_outer_ref;
use crate::logical::rewrite_subqueries::offset::build_row_number_window_relation;
use crate::logical::rewrite_subqueries::scalar::{
    is_count_aggregate_expr, schema_contains_map, wrap_correlated_single_row_guard_expr,
};

const MAX_GROUPED_DOMAIN_WORK: usize = 16_384;

pub(crate) fn try_rewrite_empty_grouping_set_scalar_subquery(
    graph: &mut PlanGraph,
    current_left: RelationId,
    left_schema: &RelationSchema,
    subquery: RelationId,
    orig_nullable: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<(RelationId, ExpressionId)>> {
    let origin = ctx.origin;
    let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
    let Some(first_attr) = orig_sub_schema.attributes.first().cloned() else {
        return Ok(None);
    };
    let (wrappers, found_site) = unwrap_subquery_to_filter(graph, subquery, origin)?;
    let Some(FoundCorrSite::Filter(filter, filter_schema, filter_origin)) = found_site else {
        return Ok(None);
    };
    if !wrappers_have_empty_grouping_set(graph, wrappers.as_slice()) {
        return Ok(None);
    }
    if !within_grouped_domain_expansion_budget(graph, subquery, current_left) {
        return Err(PlanError::NotImplemented { origin });
    }
    if !relation_uses_only_reusable_sources(graph, current_left)
        || !relation_uses_only_reusable_sources(graph, filter.input)
    {
        return Err(PlanError::NotImplemented { origin });
    }
    if relation_contains_outer_ref(graph, filter.input) {
        return Ok(None);
    }
    let conjuncts = split_conjuncts(graph, filter.predicate)?;
    let (inner_conj, outer_conj) = split_inner_outer_conjuncts(graph, conjuncts.as_slice());
    if outer_conj.is_empty() {
        return Ok(None);
    }
    if !wrappers_have_generate(wrappers.as_slice())
        && !outer_conj_has_direct_or_injective_eq(graph, outer_conj.as_slice())
    {
        return Ok(None);
    }
    let outer_attrs = collect_outer_ref_attributes(graph, outer_conj.as_slice(), left_schema);
    if outer_attrs.is_empty() {
        return Ok(None);
    }
    let inner_pred = combine_conjuncts(
        graph,
        inner_conj.as_slice(),
        ctx.boolean_type,
        ctx.and_name,
        origin,
    )?;
    let base_relation = match inner_pred {
        Some(pred) => graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: filter.input,
                predicate: pred,
            }),
            schema: Deferred::Ready(filter_schema.clone()),
            origin: filter_origin,
        })?,
        None => filter.input,
    };

    let seeded = build_seeded_empty_gs_base(
        graph,
        EmptyGsBaseInput {
            current_left,
            outer_attrs: outer_attrs.as_slice(),
            base_relation,
            filter_schema: &filter_schema,
            outer_conj: outer_conj.as_slice(),
        },
        ctx,
    )?;

    let needs_cardinality_guard =
        wrappers_may_produce_multiple_empty_gs_rows(graph, wrappers.as_slice());
    let rebuilt = rebuild_empty_gs_wrappers(
        graph,
        wrappers,
        seeded.seeded_base,
        seeded.seeded_schema,
        seeded.domain_attr_ids.as_slice(),
        &seeded.present_attr,
        ctx,
    )?;
    finish_empty_gs_scalar_join(
        graph,
        EmptyGsJoinInput {
            current_left,
            left_schema,
            rebuilt,
            outer_attrs: outer_attrs.as_slice(),
            domain_attrs: seeded.domain_attrs.as_slice(),
        },
        first_attr,
        orig_nullable,
        needs_cardinality_guard,
        ctx,
    )
}

pub(crate) fn grouping_set_has_empty_and_non_empty(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> (bool, bool, usize) {
    if grouping.is_empty() {
        return (false, false, 0);
    }
    let mut all_have_empty = true;
    let mut any_non_empty = false;
    let mut i = 0usize;
    while i < grouping.len() {
        match agg_grouping_set_clone(graph, grouping[i]) {
            Some(GroupingSetExpression::Rollup(items))
            | Some(GroupingSetExpression::Cube(items)) => {
                if !items.is_empty() {
                    any_non_empty = true;
                }
            }
            Some(GroupingSetExpression::GroupingSets(sets)) => {
                let mut has_empty = false;
                let mut s = 0usize;
                while s < sets.len() {
                    if sets[s].is_empty() {
                        has_empty = true;
                    } else {
                        any_non_empty = true;
                    }
                    s += 1;
                }
                if !has_empty {
                    all_have_empty = false;
                }
            }
            None => {
                all_have_empty = false;
            }
        }
        i += 1;
    }
    if !all_have_empty {
        return (false, false, 0);
    }
    let flat = flatten_agg_grouping(graph, grouping);
    (true, any_non_empty, flat.len())
}

#[derive(Clone, Copy)]
struct EmptyGsBaseInput<'a> {
    current_left: RelationId,
    outer_attrs: &'a [Attribute],
    base_relation: RelationId,
    filter_schema: &'a RelationSchema,
    outer_conj: &'a [ExpressionId],
}

#[derive(Clone, Copy)]
struct EmptyGsJoinInput<'a> {
    current_left: RelationId,
    left_schema: &'a RelationSchema,
    rebuilt: RelationId,
    outer_attrs: &'a [Attribute],
    domain_attrs: &'a [Attribute],
}

struct EmptyGsAggWrapper {
    agg: Aggregate,
    schema: RelationSchema,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct EmptyGsAggContext<'a> {
    domain_attr_ids: &'a [AttributeId],
    present_attr: &'a Attribute,
    ctx: SubqueryRewriteContext<'a>,
}

struct SeededEmptyGsBase {
    seeded_base: RelationId,
    seeded_schema: RelationSchema,
    domain_attrs: Vec<Attribute>,
    domain_attr_ids: Vec<AttributeId>,
    present_attr: Attribute,
}

type DomainProjectionSpec = (
    Vec<SelectItem>,
    Vec<Attribute>,
    Vec<AttributeId>,
    Vec<(AttributeId, AttributeId)>,
);

fn wrapper_has_empty_grouping_set(graph: &PlanGraph, wrapper: &OuterFilterWrapper) -> bool {
    match wrapper {
        OuterFilterWrapper::Aggregate(agg, _, _) => {
            let (has_empty, _, _) =
                grouping_set_has_empty_and_non_empty(graph, agg.grouping.as_slice());
            has_empty
        }
        _ => false,
    }
}

fn wrappers_have_empty_grouping_set(graph: &PlanGraph, wrappers: &[OuterFilterWrapper]) -> bool {
    // `wrappers` is ordered outermost-first. Inspect from innermost upward so we only seed
    // when the innermost `Aggregate` (which directly sees `present_attr`) has an empty set.
    let mut i = wrappers.len();
    while i > 0 {
        i -= 1;
        if matches!(wrappers[i], OuterFilterWrapper::Aggregate(_, _, _)) {
            return wrapper_has_empty_grouping_set(graph, &wrappers[i]);
        }
    }
    false
}

fn wrappers_have_generate(wrappers: &[OuterFilterWrapper]) -> bool {
    let mut i = 0usize;
    while i < wrappers.len() {
        if matches!(wrappers[i], OuterFilterWrapper::Generate(_, _, _, _)) {
            return true;
        }
        i += 1;
    }
    false
}

#[expect(clippy::match_like_matches_macro)]
fn is_utf8_type_id(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    match graph.data_type(dt_id) {
        Some(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => true,
        _ => false,
    }
}

#[expect(clippy::match_like_matches_macro)]
fn is_int_or_bool_type_id(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    match graph.data_type(dt_id) {
        Some(
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64,
        ) => true,
        _ => false,
    }
}

fn expr_is_direct_or_injective_cast_to_string(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(e) = graph.expression(id) else {
        return false;
    };
    match &e.kind {
        ExpressionKind::Column(_) | ExpressionKind::OuterReference { .. } => true,
        ExpressionKind::Cast(cast) => {
            if !is_utf8_type_id(graph, cast.target_type) {
                return false;
            }
            match graph.expression_field(cast.expression) {
                Some(f) => is_int_or_bool_type_id(graph, f.data_type),
                None => false,
            }
        }
        _ => false,
    }
}

fn outer_conj_has_direct_or_injective_eq(graph: &PlanGraph, outer_conj: &[ExpressionId]) -> bool {
    let mut i = 0usize;
    while i < outer_conj.len() {
        if let Some(expr) = graph.expression(outer_conj[i])
            && let ExpressionKind::Binary {
                operator: BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom,
                left,
                right,
            } = expr.kind
            && expr_is_direct_or_injective_cast_to_string(graph, left)
            && expr_is_direct_or_injective_cast_to_string(graph, right)
        {
            return true;
        }
        i += 1;
    }
    false
}

fn collect_outer_ref_attributes(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    left_schema: &RelationSchema,
) -> Vec<Attribute> {
    struct CollectOuterAttrsVisitor<'a> {
        left_schema: &'a RelationSchema,
        out: Vec<Attribute>,
    }
    impl ExpressionVisitor for CollectOuterAttrsVisitor<'_> {
        fn visit(
            &mut self,
            _graph: &PlanGraph,
            _id: ExpressionId,
            expr: &Expression,
        ) -> PlanResult<WalkControl> {
            match expr.kind {
                ExpressionKind::OuterReference { attribute }
                | ExpressionKind::Column(ColumnReference::Resolved(attribute)) => {
                    let already = attrs_contain_id(self.out.as_slice(), attribute);
                    if !already
                        && let Some(attr) = self.left_schema.find_attribute(attribute).cloned()
                    {
                        self.out.push(attr);
                    }
                    return Ok(WalkControl::SkipChildren);
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        }
    }
    let mut visitor = CollectOuterAttrsVisitor {
        left_schema,
        out: Vec::new(),
    };
    let _ = walk_expressions_unique(graph, exprs, &mut visitor);
    visitor.out
}

fn attrs_contain_id(attrs: &[Attribute], target: AttributeId) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < attrs.len() && !found {
        if attrs[i].id.0 == target.0 {
            found = true;
        }
        i += 1;
    }
    found
}

struct OuterRefRemapRewriter<'a> {
    mapping: &'a [(AttributeId, AttributeId)],
}

impl ExpressionRewriter for OuterRefRemapRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::OuterReference { attribute }
            | ExpressionKind::Column(ColumnReference::Resolved(attribute)) => {
                if let Some(target_id) = find_attribute_mapping(self.mapping, attribute) {
                    return graph.add_expression(Expression {
                        kind: ExpressionKind::Column(ColumnReference::Resolved(target_id)),
                        field: expression.field,
                        properties: expression.properties,
                        origin,
                    });
                }
            }
            _ => {}
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn find_attribute_mapping(
    mapping: &[(AttributeId, AttributeId)],
    target: AttributeId,
) -> Option<AttributeId> {
    let mut found = None;
    let mut i = 0usize;
    while i < mapping.len() && found.is_none() {
        if mapping[i].0.0 == target.0 {
            found = Some(mapping[i].1);
        }
        i += 1;
    }
    found
}

fn is_count_star_call(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if call.is_distinct || !is_count_aggregate_expr(graph, expr_id) {
        return false;
    }
    if call.arguments.is_empty() {
        return true;
    }
    if call.arguments.len() == 1
        && let Some(arg_expr) = graph.expression(call.arguments[0].expression)
        && let ExpressionKind::Literal(tv) = &arg_expr.kind
        && tv.value.is_some()
    {
        return true;
    }
    false
}

fn rewrite_count_star_to_present_col(
    graph: &mut PlanGraph,
    agg_exprs: Vec<ExpressionId>,
    present_col: ExpressionId,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(agg_exprs.len());
    let mut i = 0usize;
    while i < agg_exprs.len() {
        let expr_id = agg_exprs[i];
        if is_count_star_call(graph, expr_id) {
            let expr = graph.require_expression(expr_id, origin)?.clone();
            if let ExpressionKind::FunctionCall(mut call) = expr.kind {
                call.arguments = vec![CallArgument {
                    name: None,
                    expression: present_col,
                }];
                let rewritten_expr = graph.add_expression(Expression {
                    kind: ExpressionKind::FunctionCall(call),
                    field: expr.field,
                    properties: expr.properties,
                    origin: expr.origin,
                })?;
                out.push(rewritten_expr);
            } else {
                out.push(expr_id);
            }
        } else {
            out.push(expr_id);
        }
        i += 1;
    }
    Ok(out)
}

fn build_present_count_and_gid_exprs(
    graph: &mut PlanGraph,
    ctx: SubqueryRewriteContext<'_>,
    present_col: ExpressionId,
) -> PlanResult<(ExpressionId, Attribute, ExpressionId, Attribute)> {
    let cnt_sym = graph.intern_symbol("__sail_domain_present_cnt")?;
    let (cnt_expr, cnt_type, cnt_nullable) = add_prepared_system_call(
        graph,
        ctx,
        SubqueryPreparedCallKind::CountBoolean,
        vec![CallArgument {
            name: None,
            expression: present_col,
        }],
        cnt_sym,
        &DataType::Int64,
        false,
    )?;
    let cnt_attr = Attribute {
        id: graph.allocate_attribute_id()?,
        field: Field::new(cnt_sym, cnt_type, cnt_nullable),
    };

    let gid_sym = graph.intern_symbol("__sail_domain_empty_gid")?;
    let (gid_expr, gid_type, gid_nullable) = add_prepared_system_call(
        graph,
        ctx,
        SubqueryPreparedCallKind::GroupingId,
        Vec::new(),
        gid_sym,
        &DataType::Int64,
        false,
    )?;
    let gid_attr = Attribute {
        id: graph.allocate_attribute_id()?,
        field: Field::new(gid_sym, gid_type, gid_nullable),
    };
    Ok((cnt_expr, cnt_attr, gid_expr, gid_attr))
}

struct RefreshColumnNullabilityRewriter<'a> {
    schema: &'a RelationSchema,
}

impl ExpressionRewriter for RefreshColumnNullabilityRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        if let Some(attr_id) = expression.kind.as_resolved_column()
            && let Some(attr) = self.schema.find_attribute(attr_id)
        {
            let target_nullable = attr.field.nullable;
            if let Deferred::Ready(mut field) = expression.field {
                field.nullable = target_nullable;
                return graph.add_expression(Expression {
                    kind: expression.kind,
                    field: Deferred::Ready(field),
                    properties: expression.properties,
                    origin: expression.origin,
                });
            }
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn refresh_expr_list_nullability(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    schema: &RelationSchema,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        let mut rewriter = RefreshColumnNullabilityRewriter { schema };
        out.push(rewrite_expression(graph, exprs[i], false, &mut rewriter)?);
        i += 1;
    }
    Ok(out)
}

fn rebuild_non_empty_gs_wrapper(
    graph: &mut PlanGraph,
    wrapper: OuterFilterWrapper,
    rebuilt: RelationId,
    current_schema: RelationSchema,
    domain_attr_ids: &[AttributeId],
) -> PlanResult<(RelationId, RelationSchema)> {
    let single = rebuild_outer_filter_wrappers(
        graph,
        vec![wrapper],
        rebuilt,
        current_schema,
        domain_attr_ids,
    )?;
    let next_schema = graph
        .require_relation_schema(single, Origin::none())?
        .clone();
    Ok((single, next_schema))
}

fn rebuild_empty_gs_wrapper_step(
    graph: &mut PlanGraph,
    wrapper: OuterFilterWrapper,
    rebuilt: RelationId,
    current_schema: RelationSchema,
    agg_ctx: EmptyGsAggContext<'_>,
    handled_empty_gs: &mut bool,
) -> PlanResult<(RelationId, RelationSchema)> {
    match wrapper {
        OuterFilterWrapper::Aggregate(agg, schema, origin) => rebuild_empty_gs_aggregate_wrapper(
            graph,
            EmptyGsAggWrapper {
                agg,
                schema,
                origin,
            },
            rebuilt,
            &current_schema,
            agg_ctx,
            handled_empty_gs,
        ),
        other => rebuild_non_empty_gs_wrapper(
            graph,
            other,
            rebuilt,
            current_schema,
            agg_ctx.domain_attr_ids,
        ),
    }
}

fn rebuild_empty_gs_wrappers(
    graph: &mut PlanGraph,
    mut wrappers: Vec<OuterFilterWrapper>,
    mut rebuilt: RelationId,
    mut current_schema: RelationSchema,
    domain_attr_ids: &[AttributeId],
    present_attr: &Attribute,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let agg_ctx = EmptyGsAggContext {
        domain_attr_ids,
        present_attr,
        ctx,
    };
    let mut handled_empty_gs = false;
    while let Some(wrapper) = wrappers.pop() {
        let (next_relation, next_schema) = rebuild_empty_gs_wrapper_step(
            graph,
            wrapper,
            rebuilt,
            current_schema,
            agg_ctx,
            &mut handled_empty_gs,
        )?;
        rebuilt = next_relation;
        current_schema = next_schema;
    }
    Ok(rebuilt)
}

fn rebuild_empty_gs_aggregate_wrapper(
    graph: &mut PlanGraph,
    wrapper: EmptyGsAggWrapper,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    agg_ctx: EmptyGsAggContext<'_>,
    handled_empty_gs: &mut bool,
) -> PlanResult<(RelationId, RelationSchema)> {
    let mut agg = wrapper.agg;
    let mut agg_schema = wrapper.schema;
    let wrapper_origin = wrapper.origin;
    agg.grouping = refresh_expr_list_nullability(graph, agg.grouping.as_slice(), current_schema)?;
    agg.aggregates =
        refresh_expr_list_nullability(graph, agg.aggregates.as_slice(), current_schema)?;
    let (has_empty, any_non_empty, gs_width) = if agg.grouping.is_empty() {
        (true, false, 0)
    } else {
        grouping_set_has_empty_and_non_empty(graph, agg.grouping.as_slice())
    };
    if *handled_empty_gs || !has_empty || gs_width > 62 {
        return rebuild_agg_wrapper_with_corr(
            graph,
            agg,
            agg_schema,
            rebuilt,
            current_schema,
            agg_ctx.domain_attr_ids,
            wrapper_origin,
        );
    }
    *handled_empty_gs = true;
    let present_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(agg_ctx.present_attr.id)),
        field: Deferred::Ready(Field::new(
            agg_ctx.present_attr.field.name,
            agg_ctx.present_attr.field.data_type,
            true,
        )),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: wrapper_origin,
    })?;
    agg.aggregates =
        rewrite_count_star_to_present_col(graph, agg.aggregates, present_col, wrapper_origin)?;
    let wrapper_ctx = agg_ctx.ctx.with_origin(wrapper_origin);
    let filter_attrs = if any_non_empty && gs_width > 0 {
        let (cnt_expr, cnt_attr, gid_expr, gid_attr) =
            build_present_count_and_gid_exprs(graph, wrapper_ctx, present_col)?;
        agg.aggregates.push(cnt_expr);
        agg.aggregate_aliases.push(Some(cnt_attr.field.name));
        agg_schema.attributes.push(cnt_attr.clone());
        agg.aggregates.push(gid_expr);
        agg.aggregate_aliases.push(Some(gid_attr.field.name));
        agg_schema.attributes.push(gid_attr.clone());
        Some((cnt_attr, gid_attr))
    } else {
        None
    };
    let (agg_relation, out_schema) = rebuild_agg_wrapper_with_corr(
        graph,
        agg,
        agg_schema,
        rebuilt,
        current_schema,
        agg_ctx.domain_attr_ids,
        wrapper_origin,
    )?;
    if let Some((cnt_attr, gid_attr)) = filter_attrs {
        let filtered = filter_empty_gs_rows(
            graph,
            agg_relation,
            &out_schema,
            &cnt_attr,
            &gid_attr,
            gs_width,
            wrapper_ctx,
        )?;
        Ok((filtered, out_schema))
    } else {
        Ok((agg_relation, out_schema))
    }
}

fn filter_empty_gs_rows(
    graph: &mut PlanGraph,
    agg_relation: RelationId,
    out_schema: &RelationSchema,
    cnt_attr: &Attribute,
    gid_attr: &Attribute,
    gs_width: usize,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let wrapper_origin = ctx.origin;
    let boolean_type = ctx.boolean_type;
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let zero_val = graph.add_value(Value::Int64(0))?;
    let zero_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(zero_val),
        }),
        field: Deferred::Ready(Field::new(cnt_attr.field.name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin: wrapper_origin,
    })?;
    let cnt_ref = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(cnt_attr.id)),
        field: Deferred::Ready(cnt_attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: wrapper_origin,
    })?;
    let gt_name = graph.intern_symbol("gt")?;
    let has_rows = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: cnt_ref,
            right: zero_lit,
        },
        field: Deferred::Ready(Field::new(gt_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: wrapper_origin,
    })?;
    let full_mask = (1i64 << gs_width) - 1;
    let mask_val = graph.add_value(Value::Int64(full_mask))?;
    let mask_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(mask_val),
        }),
        field: Deferred::Ready(Field::new(gid_attr.field.name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin: wrapper_origin,
    })?;
    let gid_ref = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(gid_attr.id)),
        field: Deferred::Ready(gid_attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: wrapper_origin,
    })?;
    let eq_name = graph.intern_symbol("eq")?;
    let is_empty_set = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: gid_ref,
            right: mask_lit,
        },
        field: Deferred::Ready(Field::new(eq_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: wrapper_origin,
    })?;
    let or_name = graph.intern_symbol("or")?;
    let keep_pred = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left: has_rows,
            right: is_empty_set,
        },
        field: Deferred::Ready(Field::new(or_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: wrapper_origin,
    })?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: agg_relation,
            predicate: keep_pred,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin: wrapper_origin,
    })
}

fn build_domain_projection_items(
    graph: &mut PlanGraph,
    outer_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<DomainProjectionSpec> {
    let mut domain_items = Vec::with_capacity(outer_attrs.len());
    let mut domain_attrs = Vec::with_capacity(outer_attrs.len());
    let mut domain_attr_ids = Vec::with_capacity(outer_attrs.len());
    let mut mapping = Vec::with_capacity(outer_attrs.len());
    let mut i = 0usize;
    while i < outer_attrs.len() {
        let oa = &outer_attrs[i];
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(oa.id)),
            field: Deferred::Ready(oa.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let fresh_id = graph.allocate_attribute_id()?;
        domain_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(oa.field.name),
            metadata: None,
        });
        domain_attrs.push(Attribute {
            id: fresh_id,
            field: oa.field.clone(),
        });
        domain_attr_ids.push(fresh_id);
        mapping.push((oa.id, fresh_id));
        i += 1;
    }
    Ok((domain_items, domain_attrs, domain_attr_ids, mapping))
}

pub(crate) fn build_null_safe_domain_join_keys(
    graph: &mut PlanGraph,
    outer_attrs: &[Attribute],
    domain_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut final_equi = Vec::with_capacity(outer_attrs.len());
    let mut j = 0usize;
    while j < outer_attrs.len() {
        let oa = &outer_attrs[j];
        let da = &domain_attrs[j];
        let left_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(oa.id)),
            field: Deferred::Ready(oa.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let right_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(da.id)),
            field: Deferred::Ready(da.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        final_equi.push(JoinKeyPair {
            left: left_col,
            right: right_col,
            null_safe: true,
        });
        j += 1;
    }
    Ok(final_equi)
}

fn build_seeded_empty_gs_base(
    graph: &mut PlanGraph,
    input: EmptyGsBaseInput<'_>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<SeededEmptyGsBase> {
    let origin = ctx.origin;
    let (domain_items, domain_attrs, domain_attr_ids, mapping) =
        build_domain_projection_items(graph, input.outer_attrs, origin)?;
    let domain_schema = RelationSchema::new(domain_attrs.clone());
    let domain_proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: input.current_left,
            items: domain_items,
        }),
        schema: Deferred::Ready(domain_schema.clone()),
        origin,
    })?;
    let domain_relation = graph.add_relation_detached(Relation {
        kind: RelationKind::Distinct(Distinct {
            input: domain_proj,
            on_expressions: None,
        }),
        schema: Deferred::Ready(domain_schema.clone()),
        origin,
    })?;

    let (marked_base, marked_schema, present_attr) = attach_domain_present_marker(
        graph,
        input.base_relation,
        input.filter_schema,
        ctx.boolean_type,
        origin,
    )?;

    let outer_pred = combine_conjuncts(
        graph,
        input.outer_conj,
        ctx.boolean_type,
        ctx.and_name,
        origin,
    )?;
    let remapped_pred = match outer_pred {
        Some(p) => {
            let mut rewriter = OuterRefRemapRewriter {
                mapping: mapping.as_slice(),
            };
            Some(rewrite_expression(graph, p, false, &mut rewriter)?)
        }
        None => None,
    };
    let (seed_equi, seed_residual) = split_join_equi_keys(
        graph,
        remapped_pred,
        &domain_schema,
        &marked_schema,
        ctx.boolean_type,
        ctx.and_name,
        origin,
    )?;
    let seeded_schema = build_join_schema(JoinKind::LeftOuter, &domain_schema, &marked_schema);
    let seeded_base = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: domain_relation,
            right: marked_base,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: seed_equi,
                filter: seed_residual,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(seeded_schema.clone()),
        origin,
    })?;
    Ok(SeededEmptyGsBase {
        seeded_base,
        seeded_schema,
        domain_attrs,
        domain_attr_ids,
        present_attr,
    })
}

fn attach_domain_present_marker(
    graph: &mut PlanGraph,
    base_relation: RelationId,
    filter_schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Attribute)> {
    let present_name = graph.intern_symbol("__sail_domain_present")?;
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(present_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let present_attr = Attribute {
        id: graph.allocate_attribute_id()?,
        field: Field::new(present_name, boolean_type, false),
    };
    let mut base_items = Vec::with_capacity(filter_schema.attributes.len() + 1);
    let mut marked_attrs = Vec::with_capacity(filter_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        filter_schema.attributes.as_slice(),
        origin,
        &mut base_items,
        &mut marked_attrs,
    )?;
    base_items.push(SelectItem::Expression {
        expression: true_expr,
        alias: Some(present_name),
        metadata: None,
    });
    marked_attrs.push(present_attr.clone());
    let marked_schema = RelationSchema::new(marked_attrs);
    let marked_base = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: base_relation,
            items: base_items,
        }),
        schema: Deferred::Ready(marked_schema.clone()),
        origin,
    })?;
    Ok((marked_base, marked_schema, present_attr))
}

fn finish_empty_gs_scalar_join(
    graph: &mut PlanGraph,
    input: EmptyGsJoinInput<'_>,
    first_attr: Attribute,
    orig_nullable: bool,
    needs_cardinality_guard: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<(RelationId, ExpressionId)>> {
    let origin = ctx.origin;
    let rebuilt_schema = graph
        .require_relation_schema(input.rebuilt, origin)?
        .clone();
    let mut guarded_rn_attr: Option<Attribute> = None;
    let (join_right, join_right_schema) = if needs_cardinality_guard
        && !input.domain_attrs.is_empty()
        && ctx
            .prepared
            .find(SubqueryPreparedCallKind::RaiseError)
            .is_some()
        && ctx
            .prepared
            .find(SubqueryPreparedCallKind::RowNumber)
            .is_some()
    {
        let part_exprs = build_domain_partition_exprs(graph, input.domain_attrs, origin)?;
        let (win_rel, rn_attr) = build_row_number_window_relation(
            graph,
            input.rebuilt,
            &rebuilt_schema,
            part_exprs,
            &[],
            ctx,
        )?;
        let win_schema = graph.require_relation_schema(win_rel, origin)?.clone();
        guarded_rn_attr = Some(rn_attr);
        (win_rel, win_schema)
    } else {
        (input.rebuilt, rebuilt_schema)
    };
    let final_equi =
        build_null_safe_domain_join_keys(graph, input.outer_attrs, input.domain_attrs, origin)?;
    let out_schema = build_join_schema(JoinKind::LeftOuter, input.left_schema, &join_right_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: input.current_left,
            right: join_right,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: final_equi,
                filter: None,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(out_schema),
        origin,
    })?;
    let mut col_field = first_attr.field;
    col_field.nullable = orig_nullable;
    let col_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
        field: Deferred::Ready(col_field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let col_expr = if let Some(rn_attr) = guarded_rn_attr {
        wrap_correlated_single_row_guard_expr(graph, col_expr, &col_field, &rn_attr, ctx)?
    } else {
        col_expr
    };
    Ok(Some((joined, col_expr)))
}

fn count_relation_tree_nodes(graph: &PlanGraph, root: RelationId) -> usize {
    let mut stack = Vec::new();
    stack.push(root);
    let mut size = 0usize;
    let mut steps = 0usize;
    let max_steps = MAX_GROUPED_DOMAIN_WORK.saturating_add(1);
    while let Some(rel_id) = stack.pop() {
        size = size.saturating_add(1);
        steps = steps.saturating_add(1);
        if size > MAX_GROUPED_DOMAIN_WORK || steps > max_steps {
            return size;
        }
        if let Some(rel) = graph.relation(rel_id) {
            rel.kind.push_inputs(&mut stack);
        }
    }
    size
}

fn grouping_set_branch_and_empty_count(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(usize, usize)> {
    match agg_grouping_set_clone(graph, expr_id)? {
        GroupingSetExpression::GroupingSets(sets) => {
            if sets.is_empty() || sets.len() > 4096 {
                return Some((usize::MAX, 0));
            }
            let mut empty_count = 0usize;
            let mut i = 0usize;
            while i < sets.len() {
                if sets[i].is_empty() {
                    empty_count = empty_count.saturating_add(1);
                }
                i += 1;
            }
            Some((sets.len(), empty_count))
        }
        GroupingSetExpression::Rollup(items) => Some((items.len().saturating_add(1), 1)),
        GroupingSetExpression::Cube(items) => {
            if items.len() > 12 {
                Some((usize::MAX, 1))
            } else {
                Some((1usize << items.len(), 1))
            }
        }
    }
}

fn grouped_agg_expansion_factor(graph: &PlanGraph, rel_id: RelationId) -> Option<usize> {
    let rel = graph.relation(rel_id)?;
    let RelationKind::Aggregate(agg) = &rel.kind else {
        return Some(1);
    };
    if agg.grouping.len() != 1 {
        return Some(1);
    }
    let Some((branches, empty_sets)) = grouping_set_branch_and_empty_count(graph, agg.grouping[0])
    else {
        return Some(1);
    };
    let flat = flatten_agg_grouping(graph, agg.grouping.as_slice());
    if flat.len() > 64 {
        return None;
    }
    Some(branches.saturating_add(empty_sets))
}

fn within_grouped_domain_expansion_budget(
    graph: &PlanGraph,
    subquery: RelationId,
    outer: RelationId,
) -> bool {
    let size = count_relation_tree_nodes(graph, subquery)
        .saturating_add(count_relation_tree_nodes(graph, outer));
    if size > MAX_GROUPED_DOMAIN_WORK {
        return false;
    }
    let mut copies = 1usize;
    let mut ok = true;
    let mut stack = Vec::new();
    stack.push(subquery);
    let mut steps = 0usize;
    let max_steps = graph.relations().len().saturating_mul(2).saturating_add(4);
    while ok && !stack.is_empty() {
        let Some(rel_id) = stack.pop() else {
            break;
        };
        steps = steps.saturating_add(1);
        if steps > max_steps {
            ok = false;
        } else if let Some(rel) = graph.relation(rel_id) {
            match grouped_agg_expansion_factor(graph, rel_id) {
                Some(factor) => {
                    copies = copies.saturating_mul(factor);
                    if size.saturating_mul(copies) > MAX_GROUPED_DOMAIN_WORK {
                        ok = false;
                    } else {
                        rel.kind.push_inputs(&mut stack);
                    }
                }
                None => {
                    ok = false;
                }
            }
        }
    }
    ok && size.saturating_mul(copies) <= MAX_GROUPED_DOMAIN_WORK
}

fn relation_uses_only_reusable_sources(graph: &PlanGraph, root: RelationId) -> bool {
    let mut stack = Vec::new();
    stack.push(root);
    let mut steps = 0usize;
    let limit = graph.relations().len().saturating_mul(2).saturating_add(4);
    while let Some(rel_id) = stack.pop() {
        steps += 1;
        if steps > limit {
            return false;
        }
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        if let RelationKind::Scan(scan) = &rel.kind
            && let Deferred::Ready(source_id) = scan.source
            && let Some(source) = graph.resources().source(source_id)
            && !source.capabilities.is_reusable
        {
            return false;
        }
        rel.kind.push_inputs(&mut stack);
    }
    true
}

fn build_domain_partition_exprs(
    graph: &mut PlanGraph,
    domain_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut part_exprs = Vec::with_capacity(domain_attrs.len());
    let mut k = 0usize;
    while k < domain_attrs.len() {
        let da = &domain_attrs[k];
        part_exprs.push(graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(da.id)),
            field: Deferred::Ready(da.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?);
        k += 1;
    }
    Ok(part_exprs)
}

fn wrappers_may_produce_multiple_empty_gs_rows(
    graph: &PlanGraph,
    wrappers: &[OuterFilterWrapper],
) -> bool {
    let mut i = wrappers.len();
    while i > 0 {
        i -= 1;
        if let OuterFilterWrapper::Aggregate(agg, _, _) = &wrappers[i] {
            let mut g_i = 0usize;
            while g_i < agg.grouping.len() {
                match agg_grouping_set_clone(graph, agg.grouping[g_i]) {
                    Some(GroupingSetExpression::GroupingSets(sets)) => {
                        if sets.len() > 1 {
                            return true;
                        }
                    }
                    Some(GroupingSetExpression::Rollup(items))
                    | Some(GroupingSetExpression::Cube(items))
                        if !items.is_empty() =>
                    {
                        return true;
                    }
                    Some(GroupingSetExpression::Rollup(_))
                    | Some(GroupingSetExpression::Cube(_))
                    | None => {}
                }
                g_i += 1;
            }
            return false;
        }
    }
    false
}

#[expect(clippy::type_complexity)]
pub(crate) fn try_seed_correlated_global_aggregate(
    graph: &mut PlanGraph,
    current_left: RelationId,
    left_schema: &RelationSchema,
    subquery: RelationId,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<(RelationId, Vec<Attribute>, Vec<Attribute>)>> {
    let origin = ctx.origin;
    let mut top_wrappers: Vec<OuterFilterWrapper> = Vec::new();
    let mut cur = subquery;
    let mut visited = vec![false; graph.relations().len()];
    let mut found_agg: Option<(Aggregate, RelationSchema, Origin)> = None;
    let mut done = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
            continue;
        }
        visited[idx] = true;
        let rel = graph.require_relation(cur, origin)?.clone();
        let Deferred::Ready(rel_schema) = rel.schema else {
            return Ok(None);
        };
        match rel.kind {
            RelationKind::SubqueryAlias(alias) => {
                cur = alias.input;
            }
            RelationKind::Project(proj) => {
                if select_items_contain_outer_ref(graph, proj.items.as_slice()) {
                    return Ok(None);
                }
                cur = proj.input;
                top_wrappers.push(OuterFilterWrapper::Project(proj, rel_schema, rel.origin));
            }
            RelationKind::Filter(flt) => {
                if expression_has_outer_ref(graph, flt.predicate) {
                    return Ok(None);
                }
                cur = flt.input;
                top_wrappers.push(OuterFilterWrapper::NonCorrFilter(
                    flt, rel_schema, rel.origin,
                ));
            }
            RelationKind::Aggregate(agg) => {
                if agg.grouping.is_empty() {
                    found_agg = Some((agg, rel_schema, rel.origin));
                }
                done = true;
            }
            _ => {
                done = true;
            }
        }
    }
    let Some((agg, agg_schema, agg_origin)) = found_agg else {
        return Ok(None);
    };
    if !relation_contains_outer_ref(graph, agg.input)
        || !relation_uses_only_reusable_sources(graph, current_left)
        || !relation_uses_only_reusable_sources(graph, agg.input)
    {
        return Ok(None);
    }
    let (clean_agg_input, corr_filter) = strip_outer_filter(graph, agg.input, ctx)?;
    let Some(corr_pred) = corr_filter else {
        return Ok(None);
    };
    if relation_contains_outer_ref(graph, clean_agg_input) {
        return Ok(None);
    }
    let outer_attrs = collect_outer_ref_attributes(graph, &[corr_pred], left_schema);
    if outer_attrs.is_empty()
        || schema_contains_map(graph, &RelationSchema::new(outer_attrs.clone()))
    {
        return Ok(None);
    }
    let clean_agg_input_schema = graph
        .require_relation_schema(clean_agg_input, origin)?
        .clone();
    let seeded = build_seeded_empty_gs_base(
        graph,
        EmptyGsBaseInput {
            current_left,
            outer_attrs: outer_attrs.as_slice(),
            base_relation: clean_agg_input,
            filter_schema: &clean_agg_input_schema,
            outer_conj: &[corr_pred],
        },
        ctx,
    )?;
    top_wrappers.push(OuterFilterWrapper::Aggregate(agg, agg_schema, agg_origin));
    let rebuilt = rebuild_empty_gs_wrappers(
        graph,
        top_wrappers,
        seeded.seeded_base,
        seeded.seeded_schema,
        seeded.domain_attr_ids.as_slice(),
        &seeded.present_attr,
        ctx,
    )?;
    Ok(Some((rebuilt, seeded.domain_attrs, outer_attrs)))
}
