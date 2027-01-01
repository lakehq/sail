// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::remap::{
    GraphIdMaps, clear_aggregate_slot_mapping, is_analyzed_expression_kind,
    is_analyzed_logical_relation_kind, is_leaf_relation_kind, remap_expression_kind,
    remap_relation_kind,
};
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, ColumnReference, DataType, DataTypeId, Deferred, Empty,
    Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field, Join, JoinKind, Origin,
    PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem, TypedValue,
    UnaryOperator, Value,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, require_mapped_expression,
    rewrite_expression, walk_expression_unique,
};

/// Rebuilds a relation with all of its child `RelationId` inputs remapped through `mapped`.
pub(crate) fn remap_relation_children(
    graph: &mut PlanGraph,
    id: RelationId,
    relation: Relation,
    mapped: &[Option<RelationId>],
) -> PlanResult<RelationId> {
    let origin = relation.origin;
    if is_leaf_relation_kind(&relation.kind) {
        return Ok(id);
    }
    if !is_analyzed_logical_relation_kind(&relation.kind) {
        return Err(PlanError::ConstraintViolation { origin });
    }
    let mut kind =
        remap_relation_kind(&relation.kind, GraphIdMaps::relations_only(mapped), origin)?;
    clear_aggregate_slot_mapping(&mut kind);
    graph.add_relation_detached(Relation {
        kind,
        schema: relation.schema,
        origin,
    })
}

/// Rebuilds an analyzed `ExpressionKind` with all child `ExpressionId` values remapped through
/// `mapped`.
pub(crate) fn rebuild_analyzed_expression_kind(
    kind: ExpressionKind,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionKind> {
    if !is_analyzed_expression_kind(&kind) {
        return Err(PlanError::ConstraintViolation { origin });
    }
    remap_expression_kind(&kind, GraphIdMaps::expressions_only(mapped), origin)
}

pub(crate) fn rebuild_analyzed_expression(
    graph: &mut PlanGraph,
    expression: Expression,
    mapped: &[Option<ExpressionId>],
) -> PlanResult<ExpressionId> {
    let origin = expression.origin;
    let kind = rebuild_analyzed_expression_kind(expression.kind, mapped, origin)?;
    graph.add_expression(Expression {
        kind,
        field: expression.field,
        properties: expression.properties,
        origin,
    })
}
/// Combines an outer `(skip, fetch)` with an inner `(child_skip, child_fetch)`.
pub(crate) fn combine_limit(
    skip: u64,
    fetch: Option<u64>,
    child_skip: u64,
    child_fetch: Option<u64>,
) -> (u64, Option<u64>) {
    let combined_skip = skip.saturating_add(child_skip);
    let combined_fetch = match (fetch, child_fetch) {
        (Some(f), Some(cf)) => {
            let remaining = cf.saturating_sub(skip);
            Some(if f < remaining { f } else { remaining })
        }
        (Some(f), None) => Some(f),
        (None, Some(cf)) => Some(cf.saturating_sub(skip)),
        (None, None) => None,
    };
    (combined_skip, combined_fetch)
}

/// Returns the boolean literal value of `id`, if it is a non-null boolean literal.
pub(crate) fn boolean_literal_value(graph: &PlanGraph, id: ExpressionId) -> Option<bool> {
    let expression = graph.expression(id)?;
    let ExpressionKind::Literal(typed_value) = expression.kind else {
        return None;
    };
    let value_id = typed_value.value?;
    match graph.value(value_id)? {
        Value::Boolean(boolean) => Some(*boolean),
        _ => None,
    }
}

/// Returns whether `id` is a `NULL` literal of any type.
pub(crate) fn is_null_literal(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expression) = graph.expression(id) else {
        return false;
    };
    match expression.kind {
        ExpressionKind::Literal(typed_value) => typed_value.value.is_none(),
        _ => false,
    }
}

/// Returns the signed integer literal value of `id`, if it is an integer literal.
pub(crate) fn integer_literal_value(graph: &PlanGraph, id: ExpressionId) -> Option<i64> {
    let expression = graph.expression(id)?;
    let ExpressionKind::Literal(typed_value) = expression.kind else {
        return None;
    };
    let value_id = typed_value.value?;
    match graph.value(value_id)? {
        Value::Int8(v) => Some(*v as i64),
        Value::Int16(v) => Some(*v as i64),
        Value::Int32(v) => Some(*v as i64),
        Value::Int64(v) => Some(*v),
        Value::UInt8(v) => Some(*v as i64),
        Value::UInt16(v) => Some(*v as i64),
        Value::UInt32(v) => Some(*v as i64),
        Value::UInt64(v) => i64::try_from(*v).ok(),
        _ => None,
    }
}

/// Adds a typed `NULL` literal expression to `graph`.
pub(crate) fn make_null_literal(
    graph: &mut PlanGraph,
    field: Field,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let data_type = field.data_type;
    graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type,
            value: None,
        }),
        field: Deferred::Ready(Field {
            name: field.name,
            data_type,
            nullable: true,
            metadata: field.metadata,
        }),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })
}

/// Adds a resolved column reference expression for `attribute` to `graph`.
pub(crate) fn make_resolved_column(
    graph: &mut PlanGraph,
    attribute: &Attribute,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(attribute.id)),
        field: Deferred::Ready(attribute.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

/// Adds an `Empty` relation carrying `schema`.
pub(crate) fn make_empty_relation(
    graph: &mut PlanGraph,
    schema: RelationSchema,
    produce_one_row: bool,
    origin: Origin,
) -> PlanResult<RelationId> {
    graph.add_relation_detached(Relation {
        kind: RelationKind::Empty(Empty { produce_one_row }),
        schema: Deferred::Ready(schema),
        origin,
    })
}

/// Returns whether expression `id` is marked volatile (or has pending properties).
pub(crate) fn expr_is_volatile(graph: &PlanGraph, id: ExpressionId) -> bool {
    match graph.expression(id) {
        Some(expr) => match expr.properties {
            Deferred::Ready(props) => props.volatile,
            Deferred::Pending(_) => true,
        },
        None => true,
    }
}

/// Returns whether any expression in a `Project` is volatile.
pub(crate) fn project_has_volatile_expression(graph: &PlanGraph, project: &Project) -> bool {
    let mut i = 0usize;
    while i < project.items.len() {
        let is_vol = match &project.items[i] {
            SelectItem::Expression { expression, .. } => expr_is_volatile(graph, *expression),
            _ => true,
        };
        if is_vol {
            return true;
        }
        i += 1;
    }
    false
}

/// Returns whether `haystack` ends with `suffix` using pure byte comparison (Aeneas-safe).
pub(crate) fn bytes_ends_with(haystack: &[u8], suffix: &[u8]) -> bool {
    if haystack.len() < suffix.len() {
        return false;
    }
    let offset = haystack.len() - suffix.len();
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < suffix.len() {
        if haystack[offset + i] != suffix[i] {
            ok = false;
        }
        i += 1;
    }
    ok
}

/// Returns whether `haystack` starts with `prefix` using pure byte comparison (Aeneas-safe).
pub(crate) fn bytes_starts_with(haystack: &[u8], prefix: &[u8]) -> bool {
    if haystack.len() < prefix.len() {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < prefix.len() {
        if haystack[i] != prefix[i] {
            ok = false;
        }
        i += 1;
    }
    ok
}

/// Returns whether `name` is one of Spark input-file metadata primitive names.
pub(crate) fn is_input_file_metadata_primitive(name: &str) -> bool {
    matches!(
        name,
        "input_file_name"
            | "spark.scalar.input_file_name"
            | "input_file_block_start"
            | "spark.scalar.input_file_block_start"
            | "input_file_block_length"
            | "spark.scalar.input_file_block_length"
    )
}

/// Returns the primitive name of a resolved `FunctionCall` expression, if any.
pub(crate) fn find_function_primitive_name(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<&str> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let Deferred::Ready(fn_id) = call.function else {
        return None;
    };
    let def = graph.resources().function(fn_id)?;
    graph.symbols().get(def.primitive.name)
}

struct InputFileMetadataVisitor {
    found: bool,
}

impl ExpressionVisitor for InputFileMetadataVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        _expression: &Expression,
    ) -> PlanResult<WalkControl> {
        if let Some(name) = find_function_primitive_name(graph, id)
            && is_input_file_metadata_primitive(name)
        {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

/// Returns whether `root` contains any `input_file_name`, `input_file_block_start`,
/// or `input_file_block_length` call.
pub(crate) fn expr_contains_input_file_metadata(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = InputFileMetadataVisitor { found: false };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

/// Returns whether any item in `project` references input-file metadata functions.
pub(crate) fn project_contains_input_file_metadata(graph: &PlanGraph, project: &Project) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < project.items.len() {
        if let SelectItem::Expression { expression, .. } = &project.items[i]
            && expr_contains_input_file_metadata(graph, *expression)
        {
            found = true;
        }
        i += 1;
    }
    found
}

struct LambdaVisitor {
    found: bool,
}

impl ExpressionVisitor for LambdaVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<WalkControl> {
        if matches!(
            expression.kind,
            ExpressionKind::Lambda(_) | ExpressionKind::LambdaVariable { .. }
        ) {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

/// Returns whether `root` contains any `Lambda` or `LambdaVariable` node.
pub(crate) fn expr_contains_lambda(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = LambdaVisitor { found: false };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

struct SubqueryOrOuterVisitor {
    found: bool,
}

impl ExpressionVisitor for SubqueryOrOuterVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<WalkControl> {
        if expression.kind.is_correlated_or_subquery() {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

/// Returns whether `root` contains any subquery or `OuterReference`.
pub(crate) fn expr_contains_subquery_or_outer(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = SubqueryOrOuterVisitor { found: false };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn is_order_irrelevant_agg_basic(name: &str) -> bool {
    matches!(
        name,
        "count"
            | "spark.agg.count"
            | "count_if"
            | "spark.agg.count_if"
            | "sum"
            | "spark.agg.sum"
            | "try_sum"
            | "spark.agg.try_sum"
            | "avg"
            | "spark.agg.avg"
            | "mean"
            | "spark.agg.mean"
            | "try_avg"
            | "spark.agg.try_avg"
            | "min"
            | "spark.agg.min"
            | "max"
            | "spark.agg.max"
    )
}

fn is_order_irrelevant_agg_bitwise_bool(name: &str) -> bool {
    matches!(
        name,
        "bit_and"
            | "spark.agg.bit_and"
            | "bit_or"
            | "spark.agg.bit_or"
            | "bit_xor"
            | "spark.agg.bit_xor"
            | "bool_and"
            | "spark.agg.bool_and"
            | "bool_or"
            | "spark.agg.bool_or"
            | "every"
            | "spark.agg.every"
            | "some"
            | "spark.agg.some"
            | "any"
            | "spark.agg.any"
    )
}

fn is_order_irrelevant_agg_stats(name: &str) -> bool {
    matches!(
        name,
        "var_pop"
            | "spark.agg.var_pop"
            | "var_samp"
            | "spark.agg.var_samp"
            | "variance"
            | "spark.agg.variance"
            | "stddev"
            | "spark.agg.stddev"
            | "stddev_pop"
            | "spark.agg.stddev_pop"
            | "stddev_samp"
            | "spark.agg.stddev_samp"
            | "std"
            | "spark.agg.std"
            | "covar_pop"
            | "spark.agg.covar_pop"
            | "covar_samp"
            | "spark.agg.covar_samp"
            | "corr"
            | "spark.agg.corr"
    )
}

fn is_order_irrelevant_agg_approx(name: &str) -> bool {
    matches!(
        name,
        "approx_count_distinct"
            | "spark.agg.approx_count_distinct"
            | "approx_percentile"
            | "spark.agg.approx_percentile"
            | "percentile_approx"
            | "spark.agg.percentile_approx"
            | "percentile"
            | "spark.agg.percentile"
            | "median"
            | "spark.agg.median"
            | "kurtosis"
            | "spark.agg.kurtosis"
            | "skewness"
            | "spark.agg.skewness"
            | "product"
            | "spark.agg.product"
            | "histogram_numeric"
            | "spark.agg.histogram_numeric"
    )
}

fn is_order_irrelevant_agg_misc(name: &str) -> bool {
    matches!(
        name,
        "hll_sketch_agg"
            | "spark.agg.hll_sketch_agg"
            | "theta_sketch_agg"
            | "spark.agg.theta_sketch_agg"
            | "bitmap_construct_agg"
            | "spark.agg.bitmap_construct_agg"
            | "bitmap_or_agg"
            | "spark.agg.bitmap_or_agg"
            | "grouping"
            | "spark.agg.grouping"
            | "grouping_id"
            | "spark.agg.grouping_id"
            | "collect_set"
            | "spark.agg.collect_set"
    )
}

/// Returns whether an aggregate primitive does not depend on input row order.
pub(crate) fn is_order_irrelevant_aggregate_primitive(name: &str) -> bool {
    if is_order_irrelevant_agg_basic(name) {
        return true;
    }
    if is_order_irrelevant_agg_bitwise_bool(name) {
        return true;
    }
    if is_order_irrelevant_agg_stats(name) {
        return true;
    }
    if is_order_irrelevant_agg_approx(name) {
        return true;
    }
    is_order_irrelevant_agg_misc(name)
}

fn is_float_order_sensitive_agg_basic(name: &str) -> bool {
    matches!(
        name,
        "sum"
            | "spark.agg.sum"
            | "try_sum"
            | "spark.agg.try_sum"
            | "avg"
            | "spark.agg.avg"
            | "mean"
            | "spark.agg.mean"
            | "try_avg"
            | "spark.agg.try_avg"
            | "product"
            | "spark.agg.product"
    )
}

fn is_float_order_sensitive_agg_stats(name: &str) -> bool {
    matches!(
        name,
        "var_pop"
            | "spark.agg.var_pop"
            | "var_samp"
            | "spark.agg.var_samp"
            | "variance"
            | "spark.agg.variance"
            | "stddev_pop"
            | "spark.agg.stddev_pop"
            | "stddev_samp"
            | "spark.agg.stddev_samp"
            | "stddev"
            | "spark.agg.stddev"
            | "std"
            | "spark.agg.std"
    )
}

fn is_float_order_sensitive_agg_cov(name: &str) -> bool {
    matches!(
        name,
        "covar_pop"
            | "spark.agg.covar_pop"
            | "covar_samp"
            | "spark.agg.covar_samp"
            | "corr"
            | "spark.agg.corr"
            | "skewness"
            | "spark.agg.skewness"
            | "kurtosis"
            | "spark.agg.kurtosis"
    )
}

fn is_float_order_sensitive_agg_name(name: &str) -> bool {
    if is_float_order_sensitive_agg_basic(name) {
        return true;
    }
    if is_float_order_sensitive_agg_stats(name) {
        return true;
    }
    is_float_order_sensitive_agg_cov(name)
}

fn is_cast_from_integer(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::Cast(cast) = &expr.kind else {
        return false;
    };
    let Some(inner_field) = graph.expression_field(cast.expression) else {
        return false;
    };
    matches!(
        graph.data_type(inner_field.data_type),
        Some(
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    )
}

fn call_args_have_volatile(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let mut arg_ids = Vec::new();
    if let Some(expr) = graph.expression(expr_id)
        && let ExpressionKind::FunctionCall(call) = &expr.kind
    {
        let mut a = 0usize;
        while a < call.arguments.len() {
            arg_ids.push(call.arguments[a].expression);
            a += 1;
        }
    }
    let mut found = false;
    let mut i = 0usize;
    while !found && i < arg_ids.len() {
        if expr_is_volatile(graph, arg_ids[i]) {
            found = true;
        }
        i += 1;
    }
    found
}

fn call_has_order_by_or_volatile_filter(graph: &PlanGraph, expr_id: ExpressionId) -> Option<bool> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    if !call.order_by.is_empty() {
        return Some(true);
    }
    match call.filter {
        Some(filter) => Some(expr_is_volatile(graph, filter)),
        None => Some(false),
    }
}

fn call_first_arg(graph: &PlanGraph, expr_id: ExpressionId) -> Option<ExpressionId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let arg = call.arguments.first()?;
    Some(arg.expression)
}

fn is_order_irrelevant_agg_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    check_float_order: bool,
) -> bool {
    let Some(name) = find_function_primitive_name(graph, expr_id) else {
        return false;
    };
    if !is_order_irrelevant_aggregate_primitive(name) {
        return false;
    }
    match call_has_order_by_or_volatile_filter(graph, expr_id) {
        Some(false) => {}
        _ => return false,
    }
    if call_args_have_volatile(graph, expr_id) {
        return false;
    }
    if check_float_order
        && is_float_order_sensitive_agg_name(name)
        && let Some(arg_id) = call_first_arg(graph, expr_id)
        && let Some(field) = graph.expression_field(arg_id)
        && data_type_contains_float(graph, field.data_type)
    {
        let is_avg = matches!(name, "avg" | "spark.agg.avg" | "mean" | "spark.agg.mean");
        if !(is_avg && is_cast_from_integer(graph, arg_id)) {
            return false;
        }
    }
    true
}

fn is_aggregate_order_irrelevant_with(
    graph: &PlanGraph,
    agg: &Aggregate,
    check_float_order: bool,
) -> bool {
    let mut g = 0usize;
    while g < agg.grouping.len() {
        if expr_is_volatile(graph, agg.grouping[g]) {
            return false;
        }
        g += 1;
    }
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < agg.aggregates.len() {
        if !is_order_irrelevant_agg_expr(graph, agg.aggregates[i], check_float_order) {
            ok = false;
        }
        i += 1;
    }
    ok
}

/// Returns whether every aggregate function in `agg` is insensitive to input row order.
pub(crate) fn is_aggregate_order_irrelevant(graph: &PlanGraph, agg: &Aggregate) -> bool {
    is_aggregate_order_irrelevant_with(graph, agg, true)
}

/// Returns whether every aggregate function in `agg` is physically insensitive to input row order,
/// matching DataFusion `OrderSensitivity::Insensitive` for arithmetic UDAFs.
pub(crate) fn is_aggregate_order_irrelevant_physical(graph: &PlanGraph, agg: &Aggregate) -> bool {
    is_aggregate_order_irrelevant_with(graph, agg, false)
}

/// Returns whether `dt_id` is or recursively contains a floating-point type.
pub(crate) fn data_type_contains_float(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    let mut stack = vec![dt_id];
    let mut visited = vec![false; graph.data_types().len()];
    while let Some(current) = stack.pop() {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(dt) = graph.data_type(current) else {
            continue;
        };
        match dt {
            DataType::Float16 | DataType::Float32 | DataType::Float64 => return true,
            DataType::List { item }
            | DataType::LargeList { item }
            | DataType::FixedSizeList { item, .. } => {
                stack.push(item.data_type);
            }
            DataType::Struct { fields } => {
                for f in fields {
                    stack.push(f.data_type);
                }
            }
            DataType::Map { key, value, .. } => {
                stack.push(key.data_type);
                stack.push(value.data_type);
            }
            DataType::Union { fields, .. } => {
                for uf in fields {
                    stack.push(uf.field.data_type);
                }
            }
            DataType::Dictionary { key, value } => {
                stack.push(*key);
                stack.push(*value);
            }
            DataType::RunEndEncoded { run_ends, values } => {
                stack.push(run_ends.data_type);
                stack.push(values.data_type);
            }
            _ => {}
        }
    }
    false
}

/// Returns whether all attributes in `attrs` are present in `schema`.
pub(crate) fn all_attrs_in_schema(attrs: &[AttributeId], schema: &RelationSchema) -> bool {
    let mut i = 0usize;
    while i < attrs.len() {
        if schema.find_attribute(attrs[i]).is_none() {
            return false;
        }
        i += 1;
    }
    true
}

/// Returns whether any attribute in `attrs` is present in `schema`.
pub(crate) fn any_attr_in_schema(attrs: &[AttributeId], schema: &RelationSchema) -> bool {
    let mut i = 0usize;
    while i < attrs.len() {
        if schema.find_attribute(attrs[i]).is_some() {
            return true;
        }
        i += 1;
    }
    false
}

/// Substitutes resolved column references `from -> to` in `root`.
pub(crate) fn substitute_attributes(
    graph: &mut PlanGraph,
    root: ExpressionId,
    substitution: &[(AttributeId, AttributeId)],
) -> PlanResult<ExpressionId> {
    let mut rewriter = AttributeSubstitutionRewriter { substitution };
    rewrite_expression(graph, root, false, &mut rewriter)
}

struct AttributeSubstitutionRewriter<'a> {
    substitution: &'a [(AttributeId, AttributeId)],
}

impl ExpressionRewriter for AttributeSubstitutionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
                let mut replaced = attribute_id;
                let mut i = 0usize;
                while i < self.substitution.len() {
                    if self.substitution[i].0 == attribute_id {
                        replaced = self.substitution[i].1;
                        break;
                    }
                    i += 1;
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(replaced)),
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

/// Substitutes resolved column references `attr -> expr_id` in `root`.
pub(crate) fn substitute_attribute_expressions(
    graph: &mut PlanGraph,
    root: ExpressionId,
    substitution: &[(AttributeId, ExpressionId)],
) -> PlanResult<ExpressionId> {
    let mut rewriter = AttributeExprSubstitutionRewriter { substitution };
    rewrite_expression(graph, root, false, &mut rewriter)
}

struct AttributeExprSubstitutionRewriter<'a> {
    substitution: &'a [(AttributeId, ExpressionId)],
}

impl ExpressionRewriter for AttributeExprSubstitutionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
                let mut found = None;
                let mut i = 0usize;
                while found.is_none() && i < self.substitution.len() {
                    let (src, dst) = self.substitution[i];
                    if src == attribute_id {
                        found = Some(dst);
                    }
                    i += 1;
                }
                match found {
                    Some(replacement) => Ok(replacement),
                    None => rebuild_analyzed_expression(graph, expression, mapped),
                }
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

/// Returns whether a relation subtree contains any side-effecting `Extension` node.
pub(crate) fn subtree_has_side_effects(graph: &PlanGraph, root: RelationId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(relation) = graph.relation(rel_id) else {
            continue;
        };
        if let RelationKind::Extension(ext) = &relation.kind
            && !ext.effect.is_read_only()
        {
            return true;
        }
        relation.kind.push_inputs(&mut stack);
    }
    false
}

/// Aligns resolved column reference nullability (and nullability-preserving unary parents) inside
/// `root` to match `left_schema` (and optional `right_schema`).
///
/// This is needed when moving a predicate from above a `Join` (whose output schema may widen
/// nullability, including after `EliminateOuterJoin` converts an outer join to an inner join) or a
/// `SetOperation` into child inputs or a join condition.
fn append_schema_nullability(schema: &RelationSchema, out: &mut Vec<(AttributeId, bool)>) {
    let mut i = 0usize;
    while i < schema.attributes.len() {
        out.push((schema.attributes[i].id, schema.attributes[i].field.nullable));
        i += 1;
    }
}

pub(crate) fn align_expression_column_nullability(
    graph: &mut PlanGraph,
    root: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: Option<&RelationSchema>,
) -> PlanResult<ExpressionId> {
    let mut entries = Vec::with_capacity(left_schema.attributes.len());
    append_schema_nullability(left_schema, &mut entries);
    if let Some(right) = right_schema {
        append_schema_nullability(right, &mut entries);
    }
    let mut rewriter = ColumnNullabilityAligner { entries };
    rewrite_expression(graph, root, false, &mut rewriter)
}

struct ColumnNullabilityAligner {
    entries: Vec<(AttributeId, bool)>,
}

impl ColumnNullabilityAligner {
    fn find_nullable(&self, attribute_id: AttributeId) -> Option<bool> {
        let mut i = 0usize;
        while i < self.entries.len() {
            if self.entries[i].0 == attribute_id {
                return Some(self.entries[i].1);
            }
            i += 1;
        }
        None
    }
}

impl ExpressionRewriter for ColumnNullabilityAligner {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
                if let Some(target_nullable) = self.find_nullable(attribute_id)
                    && let Deferred::Ready(mut field) = expression.field.clone()
                    && field.nullable != target_nullable
                {
                    field.nullable = target_nullable;
                    return graph.add_expression(Expression {
                        kind: ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                        field: Deferred::Ready(field),
                        properties: expression.properties,
                        origin,
                    });
                }
                Ok(id)
            }
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => {
                let new_child = require_mapped_expression(mapped, child, origin)?;
                let mut field = expression.field;
                if matches!(
                    operator,
                    UnaryOperator::Not | UnaryOperator::Negate | UnaryOperator::BitwiseNot
                ) && let Some(child_field) = graph.expression_field(new_child)
                    && let Deferred::Ready(ref mut f) = field
                    && f.nullable != child_field.nullable
                {
                    f.nullable = child_field.nullable;
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::Unary {
                        operator,
                        expression: new_child,
                    },
                    field,
                    properties: expression.properties,
                    origin,
                })
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn find_attr_nullable_in_schema(schema: &RelationSchema, id: AttributeId) -> Option<bool> {
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if schema.attributes[i].id == id {
            return Some(schema.attributes[i].field.nullable);
        }
        i += 1;
    }
    None
}

fn all_join_attrs_match_children(
    attrs: &[Attribute],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> bool {
    let mut i = 0usize;
    while i < attrs.len() {
        let attr_id = attrs[i].id;
        let expected = attrs[i].field.nullable;
        let child_nullable = match find_attr_nullable_in_schema(left_schema, attr_id) {
            Some(found) => Some(found),
            None => find_attr_nullable_in_schema(right_schema, attr_id),
        };
        if child_nullable != Some(expected) {
            return false;
        }
        i += 1;
    }
    true
}

/// Returns whether a join relation output schema has the same attribute nullability as its left
/// and right children (i.e. not widened by an outer join that was later converted to inner).
pub(crate) fn join_schema_matches_children(
    graph: &PlanGraph,
    relation: &Relation,
    join: &Join,
) -> bool {
    let Deferred::Ready(schema) = &relation.schema else {
        return false;
    };
    let Some(left_schema) = graph.relation_schema(join.left) else {
        return false;
    };
    let Some(right_schema) = graph.relation_schema(join.right) else {
        return false;
    };
    all_join_attrs_match_children(schema.attributes.as_slice(), left_schema, right_schema)
}

fn scan_unique_key_set(
    graph: &PlanGraph,
    scan: &sail_plan_core::graph::Scan,
    schema: &RelationSchema,
) -> Option<Vec<AttributeId>> {
    let Deferred::Ready(source_id) = scan.source else {
        return None;
    };
    let source = graph.resources().source(source_id)?;
    if source.primary_key.is_empty() {
        return None;
    }
    let projection = match &scan.read {
        Deferred::Ready(read) => read.projection.as_deref(),
        Deferred::Pending(_) => None,
    };
    let mut keys = Vec::with_capacity(source.primary_key.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < source.primary_key.len() {
        let col_idx = source.primary_key[i];
        let out_pos = match projection {
            Some(proj) => find_u32_position(proj, col_idx),
            None => Some(col_idx as usize),
        };
        match out_pos {
            Some(pos)
                if pos < schema.attributes.len() && !schema.attributes[pos].field.nullable =>
            {
                keys.push(schema.attributes[pos].id);
            }
            _ => {
                ok = false;
            }
        }
        i += 1;
    }
    if ok { Some(keys) } else { None }
}

fn find_u32_position(slice: &[u32], needle: u32) -> Option<usize> {
    let mut i = 0usize;
    while i < slice.len() {
        if slice[i] == needle {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn project_direct_source_attr(graph: &PlanGraph, item: &SelectItem) -> Option<AttributeId> {
    let SelectItem::Expression { expression, .. } = item else {
        return None;
    };
    let expr = graph.expression(*expression)?;
    match expr.kind {
        ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => Some(attr_id),
        _ => None,
    }
}

fn find_projected_attr_for_source(
    graph: &PlanGraph,
    project: &Project,
    schema: &RelationSchema,
    source_attr: AttributeId,
) -> Option<AttributeId> {
    let mut i = 0usize;
    while i < project.items.len() && i < schema.attributes.len() {
        if project_direct_source_attr(graph, &project.items[i]) == Some(source_attr) {
            return Some(schema.attributes[i].id);
        }
        i += 1;
    }
    None
}

fn map_unique_key_set_through_project(
    graph: &PlanGraph,
    project: &Project,
    schema: &RelationSchema,
    key_set: &[AttributeId],
) -> Option<Vec<AttributeId>> {
    let mut mapped = Vec::with_capacity(key_set.len());
    let mut i = 0usize;
    while i < key_set.len() {
        let out_attr = find_projected_attr_for_source(graph, project, schema, key_set[i])?;
        mapped.push(out_attr);
        i += 1;
    }
    Some(mapped)
}

fn agg_has_no_grouping_sets_helper(graph: &PlanGraph, grouping: &[ExpressionId]) -> bool {
    let mut i = 0usize;
    while i < grouping.len() {
        if let Some(expr) = graph.expression(grouping[i])
            && matches!(expr.kind, ExpressionKind::GroupingSet(_))
        {
            return false;
        }
        i += 1;
    }
    true
}

/// Computes functional unique key sets (each a list of `AttributeId`s whose combined values are
/// guaranteed unique per row) for a relation, propagating primary-key constraints from scans,
/// aggregates, distincts, and row-preserving operators.
pub(crate) fn relation_unique_key_sets(
    graph: &PlanGraph,
    rel_id: RelationId,
) -> Vec<Vec<AttributeId>> {
    relation_unique_key_sets_rec(graph, rel_id, 64)
}

fn distinct_unique_key_sets(
    graph: &PlanGraph,
    d: &sail_plan_core::graph::Distinct,
    schema: &sail_plan_core::graph::RelationSchema,
    fuel: usize,
) -> Vec<Vec<AttributeId>> {
    if d.on_expressions.is_none() {
        let mut all = Vec::with_capacity(schema.attributes.len());
        let mut i = 0usize;
        while i < schema.attributes.len() {
            all.push(schema.attributes[i].id);
            i += 1;
        }
        vec![all]
    } else {
        relation_unique_key_sets_rec(graph, d.input, fuel)
    }
}

fn project_unique_key_sets(
    graph: &PlanGraph,
    project: &sail_plan_core::graph::Project,
    schema: &sail_plan_core::graph::RelationSchema,
    fuel: usize,
) -> Vec<Vec<AttributeId>> {
    let child_sets = relation_unique_key_sets_rec(graph, project.input, fuel);
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < child_sets.len() {
        if let Some(mapped) =
            map_unique_key_set_through_project(graph, project, schema, child_sets[i].as_slice())
        {
            out.push(mapped);
        }
        i += 1;
    }
    out
}

fn aggregate_unique_key_sets(
    graph: &PlanGraph,
    agg: &sail_plan_core::graph::Aggregate,
    schema: &sail_plan_core::graph::RelationSchema,
) -> Vec<Vec<AttributeId>> {
    if !agg_has_no_grouping_sets_helper(graph, agg.grouping.as_slice()) {
        return Vec::new();
    }
    if agg.grouping.is_empty() {
        return vec![Vec::new()];
    }
    if !agg.with_grouping_expressions || schema.attributes.len() < agg.grouping.len() {
        return Vec::new();
    }
    let mut keys = Vec::with_capacity(agg.grouping.len());
    let mut i = 0usize;
    while i < agg.grouping.len() {
        keys.push(schema.attributes[i].id);
        i += 1;
    }
    vec![keys]
}

fn join_unique_key_sets(
    graph: &PlanGraph,
    join: &sail_plan_core::graph::Join,
    fuel: usize,
) -> Vec<Vec<AttributeId>> {
    match join.kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => {
            relation_unique_key_sets_rec(graph, join.left, fuel)
        }
        JoinKind::RightSemi | JoinKind::RightAnti => {
            relation_unique_key_sets_rec(graph, join.right, fuel)
        }
        _ => Vec::new(),
    }
}

fn relation_unique_key_sets_rec(
    graph: &PlanGraph,
    rel_id: RelationId,
    fuel: usize,
) -> Vec<Vec<AttributeId>> {
    if fuel == 0 {
        return Vec::new();
    }
    let Some(rel) = graph.relation(rel_id) else {
        return Vec::new();
    };
    let Deferred::Ready(ref schema) = rel.schema else {
        return Vec::new();
    };
    let next_fuel = fuel - 1;
    match &rel.kind {
        RelationKind::Scan(scan) => match scan_unique_key_set(graph, scan, schema) {
            Some(keys) => vec![keys],
            None => Vec::new(),
        },
        RelationKind::Filter(f) => relation_unique_key_sets_rec(graph, f.input, next_fuel),
        RelationKind::Sort(s) => relation_unique_key_sets_rec(graph, s.input, next_fuel),
        RelationKind::Limit(l) => relation_unique_key_sets_rec(graph, l.input, next_fuel),
        RelationKind::LocalLimit(l) => relation_unique_key_sets_rec(graph, l.input, next_fuel),
        RelationKind::Repartition(r) => relation_unique_key_sets_rec(graph, r.input, next_fuel),
        RelationKind::SubqueryAlias(a) => relation_unique_key_sets_rec(graph, a.input, next_fuel),
        RelationKind::Cooperative(c) => relation_unique_key_sets_rec(graph, c.input, next_fuel),
        RelationKind::Distinct(d) => distinct_unique_key_sets(graph, d, schema, next_fuel),
        RelationKind::Project(project) => {
            project_unique_key_sets(graph, project, schema, next_fuel)
        }
        RelationKind::Aggregate(agg) => aggregate_unique_key_sets(graph, agg, schema),
        RelationKind::Join(join) => join_unique_key_sets(graph, join, next_fuel),
        _ => Vec::new(),
    }
}

fn attr_slice_contains_id(attrs: &[AttributeId], target: AttributeId) -> bool {
    let mut i = 0usize;
    while i < attrs.len() {
        if attrs[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

/// Returns whether `available` covers every attribute in at least one unique key set of
/// `unique_sets`.
pub(crate) fn attr_set_covers_unique_key(
    available: &[AttributeId],
    unique_sets: &[Vec<AttributeId>],
) -> bool {
    let mut s = 0usize;
    while s < unique_sets.len() {
        let key_set = unique_sets[s].as_slice();
        let mut all_present = true;
        let mut k = 0usize;
        while all_present && k < key_set.len() {
            if !attr_slice_contains_id(available, key_set[k]) {
                all_present = false;
            }
            k += 1;
        }
        if all_present {
            return true;
        }
        s += 1;
    }
    false
}
