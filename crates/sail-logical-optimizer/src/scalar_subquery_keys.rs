// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::functions::expr_fn::nanvl;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{BinaryExpr, Cast, GroupingSet, ScalarFunction, TryCast};
use datafusion_expr::expr_rewriter::{NamePreserver, strip_outer_reference};
use datafusion_expr::logical_plan::{Aggregate, Filter, Projection, Subquery};
use datafusion_expr::utils::{
    collect_subquery_cols, conjunction, enumerate_grouping_sets, grouping_set_to_exprlist,
    split_conjunction,
};
use datafusion_expr::{
    Expr, ExprSchemable, JoinType, LogicalPlan, Operator, ScalarUDF, Volatility, bitwise_and, lit,
};
use projection::project_with_keys;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::OPTIMIZER_CORRELATION_KEY_PREFIX;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzMode};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::lower_cast::cast_udf_info;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::TimestampUnitDownscale;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;

use crate::float_decimal_keys::restore_cast_keys;

mod projection;

/// Normalize grouping keys for native correlated scalar aggregates and lateral join subqueries.
#[derive(Debug)]
pub struct NormalizeScalarSubqueryKeys;

impl OptimizerRule for NormalizeScalarSubqueryKeys {
    fn name(&self) -> &str {
        "normalize_scalar_subquery_keys"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if matches!(plan, LogicalPlan::Join(_)) {
            return normalize_lateral_subquery(plan, config);
        }
        normalize_subqueries(plan, config, SubqueryKind::Scalar)
    }
}

/// Normalize grouping keys for native correlated `IN` and `EXISTS` aggregates,
/// which DataFusion decorrelates before scalar subqueries.
#[derive(Debug)]
pub struct NormalizePredicateSubqueryKeys;

impl OptimizerRule for NormalizePredicateSubqueryKeys {
    fn name(&self) -> &str {
        "normalize_predicate_subquery_keys"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        normalize_subqueries(plan, config, SubqueryKind::Predicate)
    }
}

#[derive(Clone, Copy)]
enum SubqueryKind {
    Scalar,
    Predicate,
    Lateral,
}

impl SubqueryKind {
    fn subquery(self, expression: &Expr) -> Option<&Subquery> {
        match (self, expression) {
            (Self::Scalar, Expr::ScalarSubquery(query)) => Some(query),
            (Self::Predicate, Expr::Exists(exists)) => Some(&exists.subquery),
            (Self::Predicate, Expr::InSubquery(query)) => Some(&query.subquery),
            _ => None,
        }
    }

    fn subquery_mut(self, expression: &mut Expr) -> Option<&mut Subquery> {
        match (self, expression) {
            (Self::Scalar, Expr::ScalarSubquery(query)) => Some(query),
            (Self::Predicate, Expr::Exists(exists)) => Some(&mut exists.subquery),
            (Self::Predicate, Expr::InSubquery(query)) => Some(&mut query.subquery),
            _ => None,
        }
    }
}

fn normalize_subqueries(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
    kind: SubqueryKind,
) -> Result<Transformed<LogicalPlan>> {
    if !matches!(plan, LogicalPlan::Projection(_) | LogicalPlan::Filter(_))
        || !expressions_exist(&plan, |expression| {
            kind.subquery(expression)
                .is_some_and(|query| !query.outer_ref_columns.is_empty())
        })?
    {
        return Ok(Transformed::no(plan));
    }
    let names = NamePreserver::new(&plan);
    let mut reserved = BTreeSet::new();
    reserve_key_names(&mut reserved, plan.schema());
    plan.map_expressions(|expression| {
        let name = names.save(&expression);
        expression
            .transform_up(|mut expression| {
                let Some(query) = kind.subquery_mut(&mut expression) else {
                    return Ok(Transformed::no(expression));
                };
                if query.outer_ref_columns.is_empty() {
                    return Ok(Transformed::no(expression));
                }
                let result = normalize_keys(
                    &query.subquery,
                    config.alias_generator(),
                    &mut reserved,
                    kind,
                )?
                .transform_data(|plan| match kind {
                    SubqueryKind::Scalar => restore_cast_keys(&plan),
                    SubqueryKind::Predicate | SubqueryKind::Lateral => Ok(Transformed::no(plan)),
                })?;
                if result.transformed {
                    query.subquery = Arc::new(result.data);
                }
                Ok(Transformed::new_transformed(expression, result.transformed))
            })
            .map(|result| result.update_data(|expression| name.restore(expression)))
    })
}

fn normalize_lateral_subquery(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(mut join) = plan else {
        return Ok(Transformed::no(plan));
    };
    if !matches!(join.join_type, JoinType::Inner | JoinType::Left) {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }
    let has_outer = |sq: &Subquery| -> Result<bool> {
        Ok(!sq.outer_ref_columns.is_empty()
            || sq
                .subquery
                .exists(|node| Ok(node.contains_outer_reference()))?)
    };
    let is_correlated_lateral = match join.right.as_ref() {
        LogicalPlan::Subquery(sq) => has_outer(sq)?,
        LogicalPlan::SubqueryAlias(sa) => match sa.input.as_ref() {
            LogicalPlan::Subquery(sq) => has_outer(sq)?,
            _ => false,
        },
        _ => false,
    };
    if !is_correlated_lateral {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }
    let mut reserved = BTreeSet::new();
    reserve_key_names(&mut reserved, join.left.schema());
    reserve_key_names(&mut reserved, join.right.schema());
    let mut transformed = false;
    let right = match Arc::unwrap_or_clone(join.right) {
        LogicalPlan::Subquery(mut sq) => {
            let result = normalize_keys(
                &sq.subquery,
                config.alias_generator(),
                &mut reserved,
                SubqueryKind::Lateral,
            )?;
            if result.transformed {
                sq.subquery = Arc::new(result.data);
                transformed = true;
            }
            LogicalPlan::Subquery(sq)
        }
        LogicalPlan::SubqueryAlias(mut sa) => {
            sa.input = Arc::new(match Arc::unwrap_or_clone(sa.input) {
                LogicalPlan::Subquery(mut sq) => {
                    let result = normalize_keys(
                        &sq.subquery,
                        config.alias_generator(),
                        &mut reserved,
                        SubqueryKind::Lateral,
                    )?;
                    if result.transformed {
                        sq.subquery = Arc::new(result.data);
                        transformed = true;
                    }
                    LogicalPlan::Subquery(sq)
                }
                other => other,
            });
            LogicalPlan::SubqueryAlias(sa)
        }
        other => other,
    };
    join.right = Arc::new(right);
    Ok(Transformed::new_transformed(
        LogicalPlan::Join(join),
        transformed,
    ))
}

/// Returns whether `try_cast` is a lossless encoded-column unpack emitted by
/// `widen_encoded_cast_nullability` (unpacking a `Dictionary` or `RunEndEncoded` column to its
/// underlying non-`Union` value type or all-`Null` cast).
pub(crate) fn is_encoded_unpack_try_cast(try_cast: &TryCast, schema: &DFSchema) -> bool {
    let Expr::Column(column) = try_cast.expr.as_ref() else {
        return false;
    };
    let Ok((_, src_field)) = schema.qualified_field_from_column(column) else {
        return false;
    };
    let src_dt = src_field.data_type();
    if !matches!(
        src_dt,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        return false;
    }
    let unwrapped = unwrap_dictionary_and_ree(src_dt);
    if matches!(unwrapped, DataType::Union(_, _)) {
        return false;
    }
    let target = try_cast.field.data_type();
    unwrapped.is_null() || unwrapped == target
}

fn is_encoded_unpack_cast(expression: &Expr, schema: &DFSchema) -> bool {
    match expression {
        Expr::TryCast(try_cast) => is_encoded_unpack_try_cast(try_cast, schema),
        Expr::Cast(cast) => matches!(
            cast.expr.as_ref(),
            Expr::TryCast(inner) if is_encoded_unpack_try_cast(inner, schema)
        ),
        _ => false,
    }
}

fn is_sail_cast_udf(function: &ScalarFunction) -> bool {
    function.args.len() == 1 && cast_udf_info(function.func.inner().as_ref()).is_some()
}

/// Returns the single leaf [`Column`] if `expression` is a non-empty chain of single-column casts
/// (`Expr::Cast`, `Expr::TryCast`, and 1-argument Sail cast UDFs) over a [`Column`].
fn cast_chain_column(expression: &Expr) -> Option<&Column> {
    let mut current = expression;
    let mut depth = 0usize;
    loop {
        match current {
            Expr::Cast(cast) => {
                current = cast.expr.as_ref();
                depth += 1;
            }
            Expr::TryCast(try_cast) => {
                current = try_cast.expr.as_ref();
                depth += 1;
            }
            Expr::ScalarFunction(function) if is_sail_cast_udf(function) => {
                let [arg] = function.args.as_slice() else {
                    return None;
                };
                current = arg;
                depth += 1;
            }
            Expr::Column(column) if depth > 0 => return Some(column),
            _ => return None,
        }
    }
}

fn replace_cast_chain_column(chain: Expr, replacement: Expr) -> Expr {
    match chain {
        Expr::Column(_) => replacement,
        Expr::Cast(Cast { expr, field }) => Expr::Cast(Cast::new_from_field(
            Box::new(replace_cast_chain_column(*expr, replacement)),
            field,
        )),
        Expr::TryCast(TryCast { expr, field }) => Expr::TryCast(TryCast::new_from_field(
            Box::new(replace_cast_chain_column(*expr, replacement)),
            field,
        )),
        Expr::ScalarFunction(mut function) => {
            if let Some(arg) = function.args.first_mut() {
                let inner = std::mem::replace(arg, Expr::Literal(ScalarValue::Null, None));
                *arg = replace_cast_chain_column(inner, replacement);
            }
            Expr::ScalarFunction(function)
        }
        other => other,
    }
}

fn native_equality<'a>(expression: &'a Expr, schema: &DFSchema) -> Option<(&'a Expr, &'a Expr)> {
    let Expr::BinaryExpr(binary) = expression else {
        return None;
    };
    if binary.op != Operator::Eq {
        return None;
    }
    let inner_key = |expression: &Expr| {
        matches!(expression, Expr::Column(_)) || cast_chain_column(expression).is_some()
    };
    let (left, right) = (
        strip_identity_cast(&binary.left, schema),
        strip_identity_cast(&binary.right, schema),
    );
    if inner_key(left) && !binary.right.any_column_refs() && binary.right.contains_outer() {
        Some((left, &binary.right))
    } else if inner_key(right) && !binary.left.any_column_refs() && binary.left.contains_outer() {
        Some((right, &binary.left))
    } else {
        None
    }
}

/// See through the same-type metadata-free cast that compares a lifted key, which filter
/// pushdown inlines as `CAST(CAST(column AS t) AS t)` or `CAST(<udf>(...) AS t)` in a later
/// optimizer pass.
fn strip_identity_cast<'a>(expression: &'a Expr, schema: &DFSchema) -> &'a Expr {
    let Expr::Cast(cast) = expression else {
        return expression;
    };
    if !cast.field.metadata().is_empty() {
        return expression;
    }
    let inner = cast.expr.as_ref();
    let same_type = match inner {
        Expr::Cast(inner_cast) => inner_cast.field.data_type() == cast.field.data_type(),
        Expr::TryCast(inner_try_cast) => inner_try_cast.field.data_type() == cast.field.data_type(),
        Expr::ScalarFunction(func) if is_sail_cast_udf(func) => {
            inner.get_type(schema).ok().as_ref() == Some(cast.field.data_type())
        }
        _ => false,
    };
    if same_type { inner } else { expression }
}

/// Whether any expression of the node, at any depth, matches, without cloning them.
fn expressions_exist(plan: &LogicalPlan, mut matches: impl FnMut(&Expr) -> bool) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expression| {
        found = expression.exists(|expression| Ok(matches(expression)))?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

/// Reserve the field names that a generated key name could collide with.
fn reserve_key_names(reserved: &mut BTreeSet<String>, schema: &DFSchema) {
    reserved.extend(
        schema
            .fields()
            .iter()
            .map(|field| field.name())
            .filter(|name| name.starts_with(OPTIMIZER_CORRELATION_KEY_PREFIX))
            .cloned(),
    );
}

/// Families selected for grouping the input instead of the cast result.
/// Successful values must remain one-to-one; measured costly families keep computed keys.
/// INT->FLOAT and BIGINT->FLOAT/DOUBLE round distinct keys together. Floating
/// string casts need private NaN handling; floating widening remains computed.
fn injective_cast(from: &DataType, to: &DataType) -> bool {
    // Decimal digits needed by every value of each signed integer type.
    let digits = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(3),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(19),
        _ => None,
    };
    let width = |precision: u8, scale: i8| i16::from(precision) - i16::from(scale);
    let field_cast = |from: &Field, to: &Field| {
        (!from.is_nullable() || to.is_nullable())
            && injective_cast(from.data_type(), to.data_type())
    };
    let array_cast = |from: &Field, to: &Field| {
        // Late integer-array conversion regresses even low-NDV grouping.
        !(from.data_type().is_integer()
            && to.data_type().is_integer()
            && from.data_type() != to.data_type())
            && field_cast(from, to)
    };
    match (from, to) {
        _ if from == to => true,
        (DataType::Null, _) => true,
        (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            digits(from).is_some()
                || from.is_decimal()
                || matches!(
                    from,
                    DataType::Boolean
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Time32(_)
                        | DataType::Timestamp(_, _)
                        | DataType::Interval(_)
                        | DataType::Duration(TimeUnit::Microsecond | TimeUnit::Nanosecond)
                )
        }
        (DataType::Boolean, _) => digits(to).is_some(),
        (
            DataType::Decimal32(p1, s1)
            | DataType::Decimal64(p1, s1)
            | DataType::Decimal128(p1, s1)
            | DataType::Decimal256(p1, s1),
            DataType::Decimal32(p2, s2)
            | DataType::Decimal64(p2, s2)
            | DataType::Decimal128(p2, s2)
            | DataType::Decimal256(p2, s2),
        ) => width(*p2, *s2) >= width(*p1, *s1) && s2 >= s1,
        (
            DataType::Decimal32(precision, scale)
            | DataType::Decimal64(precision, scale)
            | DataType::Decimal128(precision, scale)
            | DataType::Decimal256(precision, scale),
            _,
        ) => {
            *scale == 0
                && match to {
                    DataType::Int8 => *precision <= 2,
                    DataType::Int16 => *precision <= 4,
                    DataType::Int32 => *precision <= 9,
                    // A 19-digit raw decimal key doubles storage versus the cast Int64.
                    DataType::Int64 => *precision <= 18,
                    _ => false,
                }
        }
        (
            _,
            DataType::Decimal32(precision, scale)
            | DataType::Decimal64(precision, scale)
            | DataType::Decimal128(precision, scale)
            | DataType::Decimal256(precision, scale),
        ) => digits(from).is_some_and(|needed| *scale >= 0 && width(*precision, *scale) >= needed),
        (DataType::Int8 | DataType::Int16, DataType::Float32)
        | (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Float64) => true,
        // Date32->Timestamp remains computed: late conversion regressed distributed cases.
        (DataType::Date32, DataType::Date64) => true,
        (DataType::Timestamp(from_unit, _), DataType::Timestamp(to_unit, _)) => {
            from_unit == to_unit
                || matches!(
                    (from_unit, to_unit),
                    (
                        TimeUnit::Second,
                        TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond
                    ) | (
                        TimeUnit::Millisecond,
                        TimeUnit::Microsecond | TimeUnit::Nanosecond
                    ) | (TimeUnit::Microsecond, TimeUnit::Nanosecond)
                )
        }
        (DataType::List(from), DataType::List(to))
        | (DataType::LargeList(from), DataType::LargeList(to)) => array_cast(from, to),
        (DataType::FixedSizeList(from, n), DataType::FixedSizeList(to, m)) => {
            n == m && array_cast(from, to)
        }
        (DataType::Map(from, a), DataType::Map(to, b)) => a == b && field_cast(from, to),
        (DataType::Struct(from), DataType::Struct(to)) => {
            from.len() == to.len()
                && from
                    .iter()
                    .zip(to)
                    .all(|(from, to)| from.name() == to.name() && field_cast(from, to))
        }
        _ => digits(from)
            .zip(digits(to))
            .is_some_and(|(needed, wider)| wider > needed),
    }
}

fn normalize_keys(
    plan: &LogicalPlan,
    aliases: &AliasGenerator,
    reserved: &mut BTreeSet<String>,
    kind: SubqueryKind,
) -> Result<Transformed<LogicalPlan>> {
    normalize_user_window_keys(plan.clone())?
        .transform_data(|plan| lift_keys(&plan, aliases, reserved, kind))
}

fn lift_keys(
    plan: &LogicalPlan,
    aliases: &AliasGenerator,
    reserved: &mut BTreeSet<String>,
    kind: SubqueryKind,
) -> Result<Transformed<LogicalPlan>> {
    let mut has_aggregate = false;
    let mut has_cast = false;
    let mut has_encoded_unpack_cast = false;
    let mut has_window = false;
    let mut has_grouping_sets = false;
    let mut has_column = false;
    // Most correlated subqueries need no key; find out before the full scan below.
    plan.apply(|node| {
        reserve_key_names(reserved, node.schema());
        has_aggregate |= matches!(node, LogicalPlan::Aggregate(_));
        has_window |= matches!(node, LogicalPlan::Window(_));
        has_grouping_sets |= matches!(node, LogicalPlan::Aggregate(aggregate) if has_grouping_set(&aggregate.group_expr));
        if let LogicalPlan::Filter(filter) = node {
            let input_schema = filter.input.schema();
            for expression in split_conjunction(&filter.predicate) {
                match native_equality(expression, input_schema)
                    .filter(|_| expression.contains_outer())
                {
                    Some((Expr::Column(_), _)) => has_column = true,
                    Some((inner, _)) => {
                        has_cast = true;
                        has_encoded_unpack_cast |= is_encoded_unpack_cast(inner, input_schema);
                    }
                    None => {}
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let window_only = !has_aggregate
        && matches!(kind, SubqueryKind::Predicate | SubqueryKind::Lateral)
        && has_window
        && has_cast;
    if !(has_aggregate && (has_cast || has_window || (has_grouping_sets && has_column)))
        && !window_only
    {
        return Ok(Transformed::no(plan.clone()));
    }
    let allow_volatile = has_encoded_unpack_cast && !has_window;
    let mut eligible = true;
    let mut reads_grouping_id = false;
    // An inner column compared to an outer value already selects one group per
    // outer row, so casts of that column need no separate key.
    let mut pinned = HashSet::new();
    let mut compared = HashSet::new();
    let mut always_grouped: Option<HashSet<Column>> = None;
    plan.apply(|node| {
        reads_grouping_id |= expressions_exist(node, is_grouping_id)?;
        if let LogicalPlan::Aggregate(aggregate) = node
            && has_grouping_set(&aggregate.group_expr)
        {
            // Native pull-up adds no grouping for a column that every set of every
            // grouping-set aggregate already groups.
            let (_, always) = grouping_set_columns(&aggregate.group_expr)?;
            always_grouped = Some(match always_grouped.take() {
                Some(previous) => previous.intersection(&always).cloned().collect(),
                None => always,
            });
        }
        if matches!(node, LogicalPlan::Subquery(_))
            || (!matches!(node, LogicalPlan::Filter(_)) && node.contains_outer_reference())
            || (matches!(
                node,
                LogicalPlan::Union(_)
                    | LogicalPlan::Sort(_)
                    | LogicalPlan::Limit(_)
                    | LogicalPlan::Extension(_)
            ) && !node.all_out_ref_exprs().is_empty())
        {
            eligible = false;
        }
        if let LogicalPlan::Join(join) = node {
            // Pulling a filter from an outer/semi/anti join's non-preserved side
            // changes unmatched rows; native decorrelation cannot carry that key.
            eligible &= (join.left.all_out_ref_exprs().is_empty()
                || matches!(
                    join.join_type,
                    JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
                ))
                && (join.right.all_out_ref_exprs().is_empty()
                    || matches!(
                        join.join_type,
                        JoinType::Inner
                            | JoinType::Right
                            | JoinType::RightSemi
                            | JoinType::RightAnti
                    ));
        }
        eligible &= !expressions_exist(node, |part| match part {
            Expr::ScalarSubquery(query) => {
                !has_window
                    || !query.outer_ref_columns.is_empty()
                    || query
                        .subquery
                        .exists(|node| expressions_exist(node, |expr| expr.is_volatile_node()))
                        .unwrap_or(true)
            }
            Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_) => true,
            Expr::ScalarFunction(function) => {
                !allow_volatile && function.func.signature().volatility == Volatility::Volatile
            }
            Expr::HigherOrderFunction(function) => {
                !allow_volatile && function.func.signature().volatility == Volatility::Volatile
            }
            Expr::AggregateFunction(function) => {
                !allow_volatile && function.func.signature().volatility == Volatility::Volatile
            }
            Expr::WindowFunction(function) => {
                !allow_volatile && function.fun.signature().volatility == Volatility::Volatile
            }
            _ => false,
        })?;
        if let LogicalPlan::Filter(filter) = node {
            for expression in split_conjunction(&filter.predicate)
                .into_iter()
                .filter(|expression| expression.contains_outer())
            {
                match native_equality(expression, filter.input.schema()) {
                    Some((Expr::Column(column), _)) => {
                        compared.insert(column.clone());
                        // Floating equality merges values whose casts differ, including
                        // floating leaves of arrays and structs.
                        let floating = filter
                            .input
                            .schema()
                            .qualified_field_from_column(column)
                            .is_ok_and(|(_, field)| {
                                NormalizeFloatKeys::has_float(field.data_type())
                            });
                        if !floating {
                            pinned.insert(column.name.clone());
                        }
                    }
                    Some(_) => {}
                    None => eligible = false,
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if !eligible {
        return Ok(Transformed::no(plan.clone()));
    }
    // Use private keys for grouping sets that omit correlated columns. This keeps
    // subtotal columns and grouping bits intact when the optimizer adds the keys.
    let regrouped = if has_grouping_sets {
        compared
            .iter()
            .filter(|column| {
                !always_grouped
                    .as_ref()
                    .is_some_and(|always| always.contains(*column))
            })
            .cloned()
            .collect::<Vec<_>>()
    } else {
        vec![]
    };
    for column in &regrouped {
        pinned.remove(&column.name);
    }

    // Preserve grouped producers when replacing a cast would violate native's
    // requirement that every original grouping column of a scalar subquery occurs
    // in a correlation. Like DataFusion's `check_aggregation_in_scalar_subquery`,
    // this checks only the outermost aggregate; aggregates below it may group by
    // anything, and `IN` and `EXISTS` subqueries may group by any column.
    let (mut correlations, mut keyed) = (Vec::new(), Vec::new());
    let mut domains = BTreeSet::new();
    // Discover the complete set before validating retained predicates: a deeper
    // window may require lifting the same column from an earlier filter too.
    let windowed_correlation =
        collect_window_domains(plan, false, false, window_only, &mut domains);
    domains.extend(regrouped.iter().cloned());
    if !lifted_scope(
        plan,
        &mut Vec::new(),
        &pinned,
        &mut correlations,
        &mut keyed,
        &domains,
        window_only,
    ) {
        return Ok(Transformed::no(plan.clone()));
    }
    if !has_cast && regrouped.is_empty() && !windowed_correlation {
        return Ok(Transformed::no(plan.clone()));
    }
    if matches!(kind, SubqueryKind::Scalar) {
        for aggregate in keyed {
            let correlated = collect_subquery_cols(&correlations, aggregate.input.schema())?;
            if aggregate
                .group_expr
                .iter()
                .flat_map(Expr::column_refs)
                .any(|column| !correlated.contains(column))
            {
                return Ok(Transformed::no(plan.clone()));
            }
        }
    }

    let mut lift = Lift {
        aliases,
        reserved,
        pinned: &pinned,
        domains: &domains,
        hidden: HashSet::new(),
        reads_grouping_id,
        grouping_ids_fit: true,
        open_mask: None,
        masked: false,
        grouping_set_ancestors: 0,
        window_only,
    };
    // Even without a lifted key, carrying the correlated columns partitions windows
    // and refreshes cached schemas for native pull-up.
    let (carried, pending, _) = lift.carry(plan.clone(), false)?;
    // Every lifted equality has an aggregate above it, which consumes its key.
    debug_assert!(pending.is_empty());
    // Native pull-up cannot decorrelate a masked grouping ID compared with the outer query.
    if carried == *plan
        || !lift.grouping_ids_fit
        || (lift.masked
            && carried.exists(|node| {
                Ok(node.contains_outer_reference() && expressions_exist(node, is_grouping_id)?)
            })?)
    {
        return Ok(Transformed::no(plan.clone()));
    }
    let schema = Arc::clone(plan.schema());
    Ok(Transformed::yes(if carried.schema() == &schema {
        carried
    } else {
        // The subquery output keeps its columns until native decorrelation consumes
        // its correlation keys as join inputs.
        LogicalPlan::Projection(Projection::new_from_schema(Arc::new(carried), schema))
    }))
}

/// A conversion and its original failure behavior.
enum KeyCast {
    /// A single plain `CAST(column AS T)`, eligible for the `pinned`, `float_string_nan`,
    /// and `injective_cast` shortcuts.
    Cast(FieldRef),
    /// A single `TRY_CAST(column AS T)`.
    TryCast(FieldRef),
    /// Any single-column Sail cast chain (1-arg Sail cast UDFs or multi-stage `Cast`/`TryCast`/UDF
    /// compositions such as `TimestampUnitDownscale(ConvertTz(col))`, `ToUtf8(Date(col))`, or
    /// `Cast(TryCast(encoded_col))`).
    Chain { field: FieldRef, expr: Expr },
}

impl KeyCast {
    fn field(&self) -> &FieldRef {
        match self {
            Self::Cast(field) | Self::TryCast(field) | Self::Chain { field, .. } => field,
        }
    }

    fn apply(self, expression: Expr) -> Expr {
        match self {
            Self::Cast(field) => Expr::Cast(Cast::new_from_field(Box::new(expression), field)),
            Self::TryCast(field) => {
                Expr::TryCast(TryCast::new_from_field(Box::new(expression), field))
            }
            Self::Chain { expr, .. } => replace_cast_chain_column(expr, expression),
        }
    }
}

/// The optional cast, inner column and outer comparison value.
type KeyEquality<'a> = (Option<KeyCast>, &'a Column, &'a Expr);

/// Return the cast equality that a filter below an aggregate or window hands to that operator.
fn lifted_key<'a>(
    expression: &'a Expr,
    schema: &DFSchema,
    pinned: &HashSet<String>,
    domains: &BTreeSet<Column>,
) -> Option<KeyEquality<'a>> {
    let (inner, outer) = native_equality(expression, schema)?;
    match inner {
        Expr::Column(column) if domains.contains(column) => Some((None, column, outer)),
        Expr::Cast(cast) if matches!(cast.expr.as_ref(), Expr::Column(_)) => {
            let Expr::Column(column) = cast.expr.as_ref() else {
                return None;
            };
            (!pinned.contains(&column.name))
                .then(|| (Some(KeyCast::Cast(Arc::clone(&cast.field))), column, outer))
        }
        Expr::TryCast(cast) if matches!(cast.expr.as_ref(), Expr::Column(_)) => {
            let Expr::Column(column) = cast.expr.as_ref() else {
                return None;
            };
            Some((
                Some(KeyCast::TryCast(Arc::clone(&cast.field))),
                column,
                outer,
            ))
        }
        _ => {
            let column = cast_chain_column(inner)?;
            let (_, field) = inner.to_field(schema).ok()?;
            // Always lift multi-stage cast chains and Sail cast UDFs even when `column` is pinned:
            // unlike a single `Expr::Cast(Column)`, native DataFusion pull-up cannot pull a
            // `ScalarFunction` or multi-stage cast chain above an aggregate or window.
            Some((
                Some(KeyCast::Chain {
                    field,
                    expr: inner.clone(),
                }),
                column,
                outer,
            ))
        }
    }
}

/// Split a filter's conjuncts into the cast equalities lifted to an aggregate or window above
/// it and the conjuncts it keeps, along with the outer correlations it keeps.
fn split_lifted<'a>(
    predicate: &'a Expr,
    schema: &DFSchema,
    aggregated: bool,
    pinned: &HashSet<String>,
    domains: &BTreeSet<Column>,
) -> (Vec<KeyEquality<'a>>, Vec<&'a Expr>, Vec<Expr>) {
    let (mut lifted, mut retained) = (Vec::new(), Vec::new());
    for expression in split_conjunction(predicate) {
        match lifted_key(expression, schema, pinned, domains).filter(|_| aggregated) {
            Some(equality) => lifted.push(equality),
            None => retained.push(expression),
        }
    }
    let correlations = retained
        .iter()
        .filter(|expression| expression.contains_outer())
        .map(|expression| strip_outer_reference((*expression).clone()))
        .collect();
    (lifted, retained, correlations)
}

/// Merge -0.0 and 0.0 in a floating window key, including floating leaves of arrays and structs.
fn normalize_window_key(key: &mut Expr, schema: &DFSchema) -> Result<bool> {
    if NormalizeFloatKeys::has_float(&key.get_type(schema)?)
        && !matches!(key, Expr::ScalarFunction(function) if function.func.inner().is::<NormalizeFloatKeys>())
    {
        *key = ScalarUDF::from(NormalizeFloatKeys::new()).call(vec![key.clone()]);
        return Ok(true);
    }
    Ok(false)
}

/// Find the floating domains whose filters reach a window before an aggregate.
fn collect_window_domains(
    plan: &LogicalPlan,
    aggregated: bool,
    windowed: bool,
    window_only: bool,
    domains: &mut BTreeSet<Column>,
) -> bool {
    let (aggregated, windowed) = match plan {
        LogicalPlan::Aggregate(_) => (true, false),
        LogicalPlan::Window(_) => (aggregated, aggregated || windowed || window_only),
        _ => (aggregated, windowed),
    };
    let mut found = false;
    if windowed && let LogicalPlan::Filter(filter) = plan {
        found = filter.predicate.contains_outer();
        for expression in split_conjunction(&filter.predicate) {
            if let Some((Expr::Column(column), _)) =
                native_equality(expression, filter.input.schema())
                && filter
                    .input
                    .schema()
                    .qualified_field_from_column(column)
                    .is_ok_and(|(_, field)| NormalizeFloatKeys::has_float(field.data_type()))
            {
                domains.insert(column.clone());
            }
        }
    }
    for input in plan.inputs() {
        found |= collect_window_domains(input, aggregated, windowed, window_only, domains);
    }
    found
}

/// Normalize user keys without moving volatile or nested expressions across operators.
pub(super) fn normalize_user_window_keys(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    fn visit(plan: LogicalPlan, aggregated: bool) -> Result<(Transformed<LogicalPlan>, bool)> {
        if matches!(plan, LogicalPlan::Subquery(_)) {
            return Ok((Transformed::no(plan), false));
        }
        let aggregate = matches!(plan, LogicalPlan::Aggregate(_));
        let mut correlated = false;
        let result = plan.map_children(|input| {
            let (result, input_correlated) = visit(input, aggregated || aggregate)?;
            correlated |= input_correlated;
            Ok(result)
        })?;
        let result = result.transform_data(|plan| {
            let LogicalPlan::Window(window) = &plan else {
                return Ok(Transformed::no(plan));
            };
            if !aggregated || !correlated {
                return Ok(Transformed::no(plan));
            }
            let schema = Arc::clone(window.input.schema());
            let names = NamePreserver::new(&plan);
            let result = plan.map_expressions(|expression| {
                let name = names.save(&expression);
                expression
                    .transform_up(|expression| {
                        let Expr::WindowFunction(mut function) = expression else {
                            return Ok(Transformed::no(expression));
                        };
                        let mut changed = false;
                        for key in function.params.partition_by.iter_mut().chain(
                            function
                                .params
                                .order_by
                                .iter_mut()
                                .map(|sort| &mut sort.expr),
                        ) {
                            changed |= normalize_window_key(key, &schema)?;
                        }
                        Ok(Transformed::new_transformed(
                            Expr::WindowFunction(function),
                            changed,
                        ))
                    })
                    .map(|result| result.update_data(|expression| name.restore(expression)))
            })?;
            if result.transformed {
                result.map_data(LogicalPlan::recompute_schema)
            } else {
                Ok(result)
            }
        })?;
        correlated |= matches!(&result.data, LogicalPlan::Filter(filter) if filter.predicate.contains_outer());
        Ok((result, correlated && !aggregate))
    }

    visit(plan, false).map(|(result, _)| result)
}

/// Collect the correlations that stay in their filters after cast equalities are
/// lifted, and the outermost aggregate above each lifted equality. Return false
/// if native pull-up could not carry a lifted key to the subquery's output.
fn lifted_scope<'a>(
    plan: &'a LogicalPlan,
    ancestors: &mut Vec<&'a LogicalPlan>,
    pinned: &HashSet<String>,
    correlations: &mut Vec<Expr>,
    keyed: &mut Vec<&'a Aggregate>,
    domains: &BTreeSet<Column>,
    window_only: bool,
) -> bool {
    let mut supported = true;
    if let LogicalPlan::Filter(filter) = plan {
        let nearest = ancestors.iter().rposition(|node| {
            if window_only {
                matches!(node, LogicalPlan::Window(_))
            } else {
                matches!(node, LogicalPlan::Aggregate(_))
            }
        });
        let (lifted, _, retained) = split_lifted(
            &filter.predicate,
            filter.input.schema(),
            nearest.is_some(),
            pinned,
            domains,
        );
        correlations.extend(retained);
        if let Some(nearest) = nearest.filter(|_| !lifted.is_empty()) {
            if window_only {
                supported &= ancestors.get(..=nearest).is_some_and(|slice| {
                    slice.iter().all(|node| {
                        matches!(
                            node,
                            LogicalPlan::Projection(_)
                                | LogicalPlan::Filter(_)
                                | LogicalPlan::Window(_)
                                | LogicalPlan::SubqueryAlias(_)
                        )
                    })
                });
            } else {
                // Native pull-up adds the key to the nearest aggregate, but above
                // it rebuilds only projections, filters and aggregates; any other
                // node would keep a cached schema without the key.
                // A grouping set there is given the carried key first, as below, so native
                // pull-up need not append it and shift its grouping-ID bits. An ungrouped
                // aggregate between them leaves the key for native pull-up to append.
                let mut plain = matches!(
                    ancestors.get(nearest),
                    Some(LogicalPlan::Aggregate(aggregate)) if aggregate.group_expr.is_empty()
                );
                supported &= ancestors.get(..nearest).is_some_and(|slice| {
                    slice.iter().rev().all(|node| match node {
                        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) => true,
                        LogicalPlan::Unnest(_) => !plain,
                        LogicalPlan::Aggregate(aggregate) => {
                            let grouping = has_grouping_set(&aggregate.group_expr);
                            let carried = !(grouping && plain);
                            plain |= aggregate.group_expr.is_empty();
                            carried
                        }
                        _ => false,
                    })
                });
                keyed.extend(ancestors.iter().find_map(|node| match *node {
                    LogicalPlan::Aggregate(aggregate) => Some(aggregate),
                    _ => None,
                }));
            }
        }
    }
    ancestors.push(plan);
    for input in plan.inputs() {
        supported &= lifted_scope(
            input,
            ancestors,
            pinned,
            correlations,
            keyed,
            domains,
            window_only,
        );
    }
    ancestors.pop();
    supported
}

/// A cast equality lifted from its filter to the first window or aggregate above it.
struct Pending {
    cast: Option<KeyCast>,
    column: Column,
    outer: Expr,
}

struct GroupingIdMask {
    bits: usize,
    original_type: DataType,
    physical_type: DataType,
}

/// Keep correlation inputs available until native pull-up adds them to aggregation.
struct Lift<'a> {
    aliases: &'a AliasGenerator,
    reserved: &'a mut BTreeSet<String>,
    pinned: &'a HashSet<String>,
    domains: &'a BTreeSet<Column>,
    /// Names of the keys computed for lifted cast equalities.
    hidden: HashSet<String>,
    /// Whether GROUPING or GROUPING_ID reads a grouping ID in the subquery.
    reads_grouping_id: bool,
    /// Whether the grouping ID of every grouping set given a key still fits.
    grouping_ids_fit: bool,
    /// The user's grouping-bit count and grouping-ID type of the aggregate below the
    /// current node whose duplicate sets were given a key, until another aggregate.
    open_mask: Option<GroupingIdMask>,
    /// Whether any grouping-ID read was masked.
    masked: bool,
    /// How many grouping-set aggregates are above the current node.
    grouping_set_ancestors: usize,
    /// Predicate or lateral subquery with `Window` and cast/UDF equalities but no `Aggregate`.
    window_only: bool,
}

impl Lift<'_> {
    fn carry(
        &mut self,
        plan: LogicalPlan,
        aggregated: bool,
    ) -> Result<(LogicalPlan, Vec<Pending>, BTreeSet<Column>)> {
        let mut pending = Vec::new();
        let mut keys = BTreeSet::new();
        // Rebuilding a schema looks up every expression's field, so only rebuild
        // the nodes whose inputs or expressions change.
        let mut changed = false;
        let below = aggregated
            || matches!(plan, LogicalPlan::Aggregate(_))
            || (self.window_only && matches!(plan, LogicalPlan::Window(_)));
        let grouping = matches!(&plan, LogicalPlan::Aggregate(aggregate) if has_grouping_set(&aggregate.group_expr));
        self.grouping_set_ancestors += usize::from(grouping);
        let mut masks = Vec::new();
        let plan = plan
            .map_children(|input| {
                let schema = Arc::clone(input.schema());
                let (input, input_pending, input_keys) = self.carry(input, below)?;
                changed |= &schema != input.schema();
                pending.extend(input_pending);
                keys.extend(input_keys);
                masks.extend(self.open_mask.take());
                Ok(Transformed::yes(input))
            })?
            .data;
        self.grouping_set_ancestors -= usize::from(grouping);
        // Spark's GROUPING_ID holds only the user's grouping bits. A read above the
        // aggregate that was given keys, up to the next aggregate, sees its grouping ID.
        let open = match masks.len() {
            0 => None,
            1 => masks.pop(),
            _ => {
                self.grouping_ids_fit = false;
                None
            }
        };
        let plan = match &open {
            Some(mask) => mask_grouping_id(plan, mask)?,
            None => plan,
        };
        let mut opened = None;
        let names = NamePreserver::new(&plan);
        let plan = match plan {
            LogicalPlan::Filter(filter) => {
                // Only an aggregate or window above can consume a lifted equality; filters
                // above every aggregate/window keep their predicates for native pull-up.
                let (lifted, retained, correlations) = split_lifted(
                    &filter.predicate,
                    filter.input.schema(),
                    aggregated,
                    self.pinned,
                    self.domains,
                );
                keys.extend(collect_subquery_cols(&correlations, filter.input.schema())?);
                if lifted.is_empty() {
                    LogicalPlan::Filter(filter)
                } else {
                    pending.extend(lifted.into_iter().map(|(cast, column, outer)| Pending {
                        cast,
                        column: column.clone(),
                        outer: outer.clone(),
                    }));
                    match conjunction(retained.into_iter().cloned()) {
                        Some(predicate) => {
                            LogicalPlan::Filter(Filter::try_new(predicate, filter.input)?)
                        }
                        None => Arc::unwrap_or_clone(filter.input),
                    }
                }
            }
            LogicalPlan::Projection(mut projection) => {
                let carried = keys
                    .iter()
                    .chain(pending.iter().map(|pending| &pending.column))
                    .cloned()
                    .collect::<BTreeSet<_>>();
                for key in carried {
                    if !projection.schema.has_column(&key) {
                        projection.expr.push(Expr::Column(key));
                        changed = true;
                    }
                }
                LogicalPlan::Projection(projection)
            }
            LogicalPlan::Window(mut window) => {
                if !pending.is_empty() {
                    window.input = self.materialize(window.input, &mut pending, &mut keys, true)?;
                }
                changed |= !keys.is_empty();
                let schema = Arc::clone(window.input.schema());
                // Removing the filter makes the window see all correlation groups.
                // Add their compared keys without replacing the user's partitions.
                window.window_expr = window
                    .window_expr
                    .into_iter()
                    .map(|expression| {
                        let name = names.save(&expression);
                        expression
                            .transform_up(|expression| {
                                let Expr::WindowFunction(mut function) = expression else {
                                    return Ok(Transformed::no(expression));
                                };
                                // Like the appended keys, the user's floating partitions and
                                // ordering peers merge -0.0 and 0.0.
                                if !keys.is_empty() {
                                    for key in function.params.partition_by.iter_mut().chain(
                                        function
                                            .params
                                            .order_by
                                            .iter_mut()
                                            .map(|sort| &mut sort.expr),
                                    ) {
                                        normalize_window_key(key, &schema)?;
                                    }
                                }
                                for key in &keys {
                                    let key = Expr::Column(key.clone());
                                    if !function.params.partition_by.contains(&key) {
                                        function.params.partition_by.push(key);
                                    }
                                }
                                Ok(Transformed::yes(Expr::WindowFunction(function)))
                            })
                            .map(|expression| name.restore(expression.data))
                    })
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlan::Window(window)
            }
            LogicalPlan::SubqueryAlias(alias) => {
                keys = keys
                    .into_iter()
                    .map(|key| Column::new(Some(alias.alias.clone()), key.name))
                    .collect();
                for pending in &mut pending {
                    pending.column =
                        Column::new(Some(alias.alias.clone()), pending.column.name.clone());
                }
                LogicalPlan::SubqueryAlias(alias)
            }
            LogicalPlan::Aggregate(mut aggregate) => {
                if !pending.is_empty() {
                    aggregate.input =
                        self.materialize(aggregate.input, &mut pending, &mut keys, false)?;
                    changed = true;
                }
                if has_grouping_set(&aggregate.group_expr) {
                    // A grouping set has no empty-input COUNT to compensate. Native
                    // pull-up appends each key to every set, after the first set's
                    // columns, shifting the grouping-ID bits that GROUPING reads for
                    // those columns. Prefixed keys leave every bit in place.
                    let grouped = grouping_set_to_exprlist(&aggregate.group_expr)?;
                    let mut group_expr = keys
                        .iter()
                        .filter(|key| self.hidden.contains(&key.name))
                        .map(|key| Expr::Column(key.clone()))
                        .filter(|key| !grouped.contains(&key))
                        .collect::<Vec<_>>();
                    let bits = grouped.len();
                    if !group_expr.is_empty() {
                        // Native pull-up also groups by correlated columns from below an
                        // inner aggregate, which `keys` no longer holds there.
                        let carried = keys
                            .iter()
                            .filter(|key| self.hidden.contains(&key.name))
                            .map(|key| key.name.as_str())
                            .collect::<HashSet<_>>();
                        let layout = if correlated_below_aggregate(&aggregate.input, &carried)? {
                            None
                        } else {
                            grouping_id_layout(&aggregate, &keys, self.reads_grouping_id)
                        };
                        self.grouping_ids_fit &= layout.is_some();
                        // Keys add grouping bits below the ordinal of the user's duplicate
                        // sets, which a whole grouping-ID read would then see. Native pull-up
                        // also regroups by raw correlated columns, so those keep its layout.
                        if self.reads_grouping_id
                            && let Some((_, physical_type)) = layout
                            && keys.iter().all(|key| self.hidden.contains(&key.name))
                            && let Ok(field) = aggregate
                                .schema
                                .field_with_unqualified_name(Aggregate::INTERNAL_GROUPING_ID)
                            && (physical_type != *field.data_type()
                                || grouping_id_layout(&aggregate, &BTreeSet::new(), false)
                                    .is_some_and(|(ordinal, _)| ordinal > 0))
                        {
                            opened = Some(GroupingIdMask {
                                bits,
                                original_type: field.data_type().clone(),
                                physical_type,
                            });
                            self.masked = true;
                        }
                        group_expr.append(&mut aggregate.group_expr);
                        aggregate.group_expr = group_expr;
                        changed = true;
                    }
                }
                // Leave the original grouping intact: native pull-up must still see
                // an ungrouped aggregate to compensate COUNT on an empty input. Below
                // a grouping set, a grouped aggregate keeps its keys for that one to
                // prefix; a plain one groups by them too, as native pull-up would.
                let carries = self.grouping_set_ancestors > 0
                    && (grouping || !aggregate.group_expr.is_empty());
                if carries && !grouping {
                    let missing = keys
                        .iter()
                        .filter(|key| self.hidden.contains(&key.name))
                        .map(|key| Expr::Column(key.clone()))
                        .filter(|key| !aggregate.group_expr.contains(key))
                        .collect::<Vec<_>>();
                    if !missing.is_empty() {
                        aggregate.group_expr.splice(0..0, missing);
                        changed = true;
                    }
                }
                if carries {
                    keys.retain(|key| self.hidden.contains(&key.name));
                } else {
                    keys.clear();
                }
                LogicalPlan::Aggregate(aggregate)
            }
            plan => plan,
        };
        self.open_mask = if matches!(plan, LogicalPlan::Aggregate(_)) {
            opened
        } else {
            open
        };
        // Window, Unnest, joins and aliases cache their output schema. Native
        // pull-up otherwise retains the old schema after adding a hidden key below.
        let plan = if changed {
            plan.recompute_schema()?
        } else {
            plan
        };
        Ok((plan, pending, keys))
    }

    /// Compute lifted cast keys just below the first window or aggregate above their
    /// filter, after joins and generators below it have removed their rows. Spark may
    /// cast rows an inner join removes, depending on which filters its optimizer
    /// infers; casting only the rows that reach the producer keeps errors consistent.
    fn materialize(
        &mut self,
        input: Arc<LogicalPlan>,
        pending: &mut Vec<Pending>,
        keys: &mut BTreeSet<Column>,
        windowed: bool,
    ) -> Result<Arc<LogicalPlan>> {
        let mut expressions = Vec::new();
        let mut computed: Vec<(Expr, Column)> = Vec::new();
        let mut predicates = Vec::new();
        for Pending {
            cast,
            column,
            outer,
        } in pending.drain(..)
        {
            let has_cast = cast.is_some();
            let data_type = match &cast {
                Some(cast) => cast.field().data_type().clone(),
                None => input
                    .schema()
                    .qualified_field_from_column(&column)?
                    .1
                    .data_type()
                    .clone(),
            };
            // Window partitions, aggregate groups and the outer join must use the
            // same floating equality classes; keep raw payloads in their own fields.
            let canonical =
                (cast.is_none() || windowed) && NormalizeFloatKeys::has_float(&data_type);
            let merge_nans = cast.is_none() && windowed;
            let outer = if canonical {
                normalize_private_float_key(outer, &data_type, merge_nans)
            } else {
                outer
            };
            let float_string_nan =
                if matches!(cast, Some(KeyCast::Cast(_))) && data_type.is_string() {
                    input
                        .schema()
                        .qualified_field_from_column(&column)
                        .ok()
                        .and_then(|(_, field)| match field.data_type() {
                            DataType::Float32 => {
                                Some(ScalarValue::Float32(Some(f32::from_bits(0x7fc0_0000))))
                            }
                            DataType::Float64 => Some(ScalarValue::Float64(Some(f64::from_bits(
                                0x7ff8_0000_0000_0000,
                            )))),
                            _ => None,
                        })
                } else {
                    None
                };
            // Match Spark's float-to-string shortcut, including its signed-zero
            // collapse. Only this private key merges NaN payloads; raw values stay intact.
            let (key, needs_comparison_cast) = if let Some(nan) = float_string_nan {
                (
                    ScalarUDF::from(NormalizeFloatKeys::new())
                        .call(vec![nanvl(Expr::Column(column), lit(nan))]),
                    true,
                )
            } else if !canonical
                && matches!(cast, Some(KeyCast::Cast(_)))
                && input
                    .schema()
                    .qualified_field_from_column(&column)
                    .is_ok_and(|(_, field)| injective_cast(field.data_type(), &data_type))
            {
                // Group injective casts by their input; the comparison casts each group.
                (Expr::Column(column), true)
            } else {
                let value = match cast {
                    Some(cast) => cast.apply(Expr::Column(column)),
                    None => Expr::Column(column),
                };
                let needs_cast = has_cast && !is_infallible_cast_expr(&value, input.schema());
                let key = if canonical {
                    normalize_private_float_key(value, &data_type, merge_nans)
                } else {
                    value
                };
                (key, needs_cast)
            };
            let column = if let Some((_, column)) = computed.iter().find(|(expr, _)| expr == &key) {
                column.clone()
            } else {
                let name = loop {
                    let name = self.aliases.next(OPTIMIZER_CORRELATION_KEY_PREFIX);
                    if self.reserved.insert(name.clone()) {
                        break name;
                    }
                };
                let column = Column::from_name(name);
                expressions.push(key.clone().alias(column.name.clone()));
                computed.push((key, column.clone()));
                self.hidden.insert(column.name.clone());
                column
            };
            // Keep bare keys as columns for uncast keys and infallible computed cast keys so
            // native EXISTS decorrelation preserves empty-input count-bug compensation. Deferred
            // shortcuts (raw input keys) and potentially fallible computed casts keep `Expr::Cast`
            // to cast each group or shield against filter pushdown across local predicates.
            let compared = if needs_comparison_cast {
                Expr::Cast(Cast::new(Box::new(Expr::Column(column.clone())), data_type))
            } else {
                Expr::Column(column.clone())
            };
            predicates.push(compared.eq(outer));
            keys.insert(column);
        }
        // Native pull-up retains local filters below aggregation. Evaluate casts
        // after those filters so excluded rows cannot introduce cast failures.
        let input = LogicalPlan::Projection(project_with_keys(input, expressions)?);
        Ok(Arc::new(match conjunction(predicates) {
            Some(predicate) => LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input))?),
            None => input,
        }))
    }
}

/// Returns whether a single-column cast chain is guaranteed not to raise a runtime cast error on
/// any value of its input type. Infallible lifted keys need no identity `CAST` pushdown shield.
fn is_infallible_cast_expr(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::Column(_) => true,
        Expr::TryCast(try_cast) => {
            is_infallible_cast_expr(&try_cast.expr, schema)
                && try_cast.expr.get_type(schema).is_ok_and(|src| {
                    !matches!(unwrap_dictionary_and_ree(&src), DataType::Union(_, _))
                })
        }
        Expr::Cast(cast) => {
            if !is_infallible_cast_expr(&cast.expr, schema) {
                return false;
            }
            let Ok(src) = cast.expr.get_type(schema) else {
                return false;
            };
            let tgt = cast.field.data_type();
            if &src == tgt {
                return true;
            }
            let src_leaf = unwrap_dictionary_and_ree(&src);
            if matches!(src_leaf, DataType::Union(_, _)) {
                return false;
            }
            is_infallible_scalar_cast(src_leaf, tgt)
        }
        Expr::ScalarFunction(function) if is_sail_cast_udf(function) => {
            let [arg] = function.args.as_slice() else {
                return false;
            };
            if !is_infallible_cast_expr(arg, schema) {
                return false;
            }
            let Ok(arg_dt) = arg.get_type(schema) else {
                return false;
            };
            is_infallible_sail_cast_udf(function, unwrap_dictionary_and_ree(&arg_dt))
        }
        _ => false,
    }
}

fn is_infallible_scalar_cast(from: &DataType, to: &DataType) -> bool {
    let signed_digits = |dt: &DataType| match dt {
        DataType::Int8 => Some(3u8),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(19),
        _ => None,
    };
    let unsigned_digits = |dt: &DataType| match dt {
        DataType::UInt8 => Some(3u8),
        DataType::UInt16 => Some(5),
        DataType::UInt32 => Some(10),
        DataType::UInt64 => Some(20),
        _ => None,
    };
    match (from, to) {
        _ if from == to => true,
        (DataType::Null, _) => true,
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
        ) => signed_digits(from) < signed_digits(to),
        (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
        ) => unsigned_digits(from) < unsigned_digits(to),
        (DataType::UInt8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::UInt16, DataType::Int32 | DataType::Int64)
        | (DataType::UInt32, DataType::Int64)
        | (
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32,
            DataType::Float32 | DataType::Float64,
        )
        | (
            DataType::Boolean,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View,
        )
        | (
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        )
        | (DataType::Date32, DataType::Date64)
        | (DataType::Utf8, DataType::LargeUtf8 | DataType::Utf8View)
        | (DataType::Binary, DataType::LargeBinary | DataType::BinaryView) => true,
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            u1 == u2 && tz1.is_some() == tz2.is_some()
        }
        (
            DataType::Time32(u1) | DataType::Time64(u1),
            DataType::Time32(u2) | DataType::Time64(u2),
        ) => u1 == u2,
        (
            DataType::Decimal32(p1, s1)
            | DataType::Decimal64(p1, s1)
            | DataType::Decimal128(p1, s1)
            | DataType::Decimal256(p1, s1),
            DataType::Decimal32(p2, s2)
            | DataType::Decimal64(p2, s2)
            | DataType::Decimal128(p2, s2)
            | DataType::Decimal256(p2, s2),
        ) => i16::from(*p2) - i16::from(*s2) >= i16::from(*p1) - i16::from(*s1) && s2 >= s1,
        (
            _,
            DataType::Decimal32(p, s)
            | DataType::Decimal64(p, s)
            | DataType::Decimal128(p, s)
            | DataType::Decimal256(p, s),
        ) => {
            let needed = signed_digits(from).or_else(|| unsigned_digits(from));
            needed.is_some_and(|n| *s >= 0 && i16::from(*p) - i16::from(*s) >= i16::from(n))
        }
        _ => false,
    }
}

fn is_infallible_sail_cast_udf(function: &ScalarFunction, arg_leaf: &DataType) -> bool {
    let inner = function.func.inner();
    let Some(info) = cast_udf_info(inner.as_ref()) else {
        return false;
    };
    if let Some(ts) = inner.downcast_ref::<Timestamp>() {
        return ts.is_try() && ts.null_on_overflow();
    }
    if let Some(date) = inner.downcast_ref::<Date>() {
        return match arg_leaf {
            DataType::Null
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _) => true,
            DataType::Date64 | DataType::Timestamp(_, _) => {
                date.is_try() || date.null_on_overflow()
            }
            dt if dt.is_string() => date.null_on_error(),
            _ => false,
        };
    }
    if let Some(conv) = inner.downcast_ref::<ConvertTz>() {
        return match conv.mode() {
            ConvertTzMode::TryCast => true,
            ConvertTzMode::Cast => {
                arg_leaf.is_null()
                    || matches!(
                        (
                            conv.fixed_source_tz()
                                .and_then(|s| SparkTimeZone::parse(s).ok()),
                            conv.fixed_target_tz()
                                .and_then(|s| SparkTimeZone::parse(s).ok()),
                        ),
                        (Some(src), Some(tgt))
                            if src == tgt && src.fixed_offset_secs().is_some()
                    )
            }
            ConvertTzMode::Function => false,
        };
    }
    if inner.is::<TimestampUnitDownscale>() {
        return matches!(arg_leaf, DataType::Timestamp(_, _) | DataType::Null);
    }
    if inner.is::<Time>() {
        return info.null_on_error
            || matches!(
                arg_leaf,
                DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Timestamp(_, _)
                    | DataType::Null
            );
    }
    if inner.is::<ToUtf8>() || inner.is::<ToLargeUtf8>() || inner.is::<ToUtf8View>() {
        return matches!(
            arg_leaf,
            DataType::Null
                | DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Timestamp(_, _)
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
        );
    }
    info.null_on_error
}

fn normalize_private_float_key(expr: Expr, data_type: &DataType, merge_nans: bool) -> Expr {
    let nan = if merge_nans {
        match data_type {
            DataType::Float32 => Some(ScalarValue::Float32(Some(f32::NAN))),
            DataType::Float64 => Some(ScalarValue::Float64(Some(f64::NAN))),
            _ => None,
        }
    } else {
        None
    };
    let expr = if let Some(nan) = nan {
        nanvl(expr, lit(nan))
    } else {
        expr
    };
    ScalarUDF::from(NormalizeFloatKeys::new()).call(vec![expr])
}

/// The columns that grouping expressions read, and the grouping columns of every set.
fn grouping_set_columns(group_expr: &[Expr]) -> Result<(Vec<Column>, HashSet<Column>)> {
    let expanded = enumerate_grouping_sets(group_expr.to_vec())?;
    let groups = grouping_set_to_exprlist(&expanded)?;
    let columns = groups
        .iter()
        .flat_map(|group| group.column_refs())
        .cloned()
        .collect();
    // Some rollup or cube set omits every expression.
    let always = match expanded.as_slice() {
        [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] => groups
            .iter()
            .filter(|group| sets.iter().all(|set| set.contains(group)))
            .filter_map(|group| match group {
                Expr::Column(column) => Some(column.clone()),
                _ => None,
            })
            .collect(),
        _ => HashSet::new(),
    };
    Ok((columns, always))
}

fn has_grouping_set(group_expr: &[Expr]) -> bool {
    group_expr
        .iter()
        .any(|expr| matches!(expr, Expr::GroupingSet(_)))
}

/// Whether native pull-up would group by a correlated column from below an inner
/// aggregate other than the carried keys, which the aggregate already groups by.
fn correlated_below_aggregate(plan: &LogicalPlan, carried: &HashSet<&str>) -> Result<bool> {
    plan.exists(|node| match node {
        LogicalPlan::Aggregate(aggregate) => aggregate.input.exists(|node| {
            Ok(match node {
                LogicalPlan::Filter(filter) => split_conjunction(&filter.predicate)
                    .into_iter()
                    .filter(|expression| expression.contains_outer())
                    .flat_map(Expr::column_refs)
                    .any(|column| !carried.contains(column.name.as_str())),
                node => node.contains_outer_reference(),
            })
        }),
        _ => Ok(false),
    })
}

/// Whether native pull-up can also group a grouping set by the correlation keys
/// within the 64 bits DataFusion supports for its grouping ID. An ID that GROUPING
/// or GROUPING_ID reads must also keep its type, which GROUPING literals were
/// resolved with, and a clear top bit, since GROUPING_ID casts it to BIGINT.
/// Returns the largest duplicate-set ordinal if it fits.
fn grouping_id_layout(
    aggregate: &Aggregate,
    keys: &BTreeSet<Column>,
    read: bool,
) -> Option<(usize, DataType)> {
    let mut prospective = aggregate.group_expr.clone();
    prospective.extend(keys.iter().cloned().map(Expr::Column));
    let Ok(expanded) = enumerate_grouping_sets(prospective) else {
        return None;
    };
    let (Ok(groups), [Expr::GroupingSet(GroupingSet::GroupingSets(sets))]) =
        (grouping_set_to_exprlist(&expanded), expanded.as_slice())
    else {
        return None;
    };
    // The physical plan numbers duplicate sets by which expressions they group,
    // regardless of order, and packs that ordinal above the grouping bits.
    let mut duplicates = HashMap::new();
    for set in sets {
        let mask = groups
            .iter()
            .map(|expr| set.contains(expr))
            .collect::<Vec<_>>();
        *duplicates.entry(mask).or_insert(0_usize) += 1;
    }
    let ordinal = duplicates.into_values().max().unwrap_or(1) - 1;
    let bits = groups.len() + (usize::BITS - ordinal.leading_zeros()) as usize;
    // DataFusion shifts the ordinal past the grouping bits, which overflows in
    // debug builds when there are exactly 64 of them.
    (groups.len() < 64 && bits <= 64 && (!read || bits < 64))
        .then(|| (ordinal, Aggregate::grouping_id_type(groups.len(), ordinal)))
}

pub(crate) fn is_grouping_id(expression: &Expr) -> bool {
    matches!(expression, Expr::Column(column) if column.name == Aggregate::INTERNAL_GROUPING_ID)
}

/// Keep only the user's grouping bits of every whole grouping-ID read in a node, dropping
/// the key bits and the duplicate-set ordinal above them. GROUPING already reads one bit.
fn mask_grouping_id(plan: LogicalPlan, layout: &GroupingIdMask) -> Result<LogicalPlan> {
    let mask = Expr::Literal(
        ScalarValue::UInt64(Some((1_u64 << layout.bits) - 1)).cast_to(&layout.physical_type)?,
        None,
    );
    let widened = layout.physical_type != layout.original_type;
    let names = NamePreserver::new(&plan);
    Ok(plan
        .map_expressions(|expression| {
            let name = names.save(&expression);
            Ok(expression
                .transform_down(|expression| {
                    Ok(match expression {
                        Expr::BinaryExpr(BinaryExpr {
                            ref left,
                            op: Operator::BitwiseAnd,
                            ref right,
                        }) if !widened
                            && is_grouping_id(left)
                            && matches!(right.as_ref(), Expr::Literal(..)) =>
                        {
                            Transformed::new(expression, false, TreeNodeRecursion::Jump)
                        }
                        expression if is_grouping_id(&expression) => {
                            let bits = bitwise_and(expression, mask.clone());
                            let bits = if widened {
                                datafusion_expr::cast(bits, layout.original_type.clone())
                            } else {
                                bits
                            };
                            Transformed::new(bits, true, TreeNodeRecursion::Jump)
                        }
                        expression => Transformed::no(expression),
                    })
                })?
                .update_data(|expression| name.restore(expression)))
        })?
        .data)
}

#[cfg(test)]
#[expect(clippy::panic)]
mod tests {
    use arrow::array::{Array, ArrayRef, AsArray, Float32Array, Float64Array};
    use arrow::datatypes::{Field, Float32Type, Float64Type, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::physical_expr::create_physical_expr;
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::logical_plan::EmptyRelation;
    use datafusion_expr::physical_planning_context::PhysicalPlanningContext;

    use super::*;

    #[test]
    fn float_string_shortcut_uses_private_numeric_keys_and_keeps_string_comparison() -> Result<()> {
        for from in [DataType::Float32, DataType::Float64] {
            for to in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
                for windowed in [false, true] {
                    let raw: ArrayRef = match from {
                        DataType::Float32 => Arc::new(Float32Array::from(vec![
                            Some(-0.0),
                            Some(0.0),
                            Some(f32::from_bits(0x7f80_0001)),
                            Some(f32::from_bits(0xffc0_0042)),
                            Some(1.25),
                            None,
                        ])),
                        _ => Arc::new(Float64Array::from(vec![
                            Some(-0.0),
                            Some(0.0),
                            Some(f64::from_bits(0x7ff0_0000_0000_0001)),
                            Some(f64::from_bits(0xfff8_0000_0000_0042)),
                            Some(1.25),
                            None,
                        ])),
                    };
                    let schema = Arc::new(Schema::new(vec![Field::new("raw", from.clone(), true)]));
                    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&raw)])?;
                    let input = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: Arc::new(DFSchema::try_from(schema.as_ref().clone())?),
                    }));
                    let column = Column::from_name("raw");
                    let outer = Expr::OuterReferenceColumn(
                        Arc::new(Field::new("outer", to.clone(), true)),
                        Column::from_name("outer"),
                    );
                    let mut pending = vec![Pending {
                        cast: Some(KeyCast::Cast(Arc::new(Field::new("", to.clone(), true)))),
                        column: column.clone(),
                        outer: outer.clone(),
                    }];
                    let aliases = AliasGenerator::new();
                    let mut reserved = BTreeSet::new();
                    let pinned = HashSet::new();
                    let domains = BTreeSet::new();
                    let mut lift = Lift {
                        aliases: &aliases,
                        reserved: &mut reserved,
                        pinned: &pinned,
                        domains: &domains,
                        hidden: HashSet::new(),
                        reads_grouping_id: false,
                        grouping_ids_fit: true,
                        open_mask: None,
                        masked: false,
                        grouping_set_ancestors: 0,
                        window_only: false,
                    };
                    let mut keys = BTreeSet::new();
                    let plan =
                        lift.materialize(Arc::clone(&input), &mut pending, &mut keys, windowed)?;
                    assert!(pending.is_empty());
                    assert_eq!(keys.len(), 1);
                    let LogicalPlan::Filter(filter) = plan.as_ref() else {
                        panic!("expected correlation filter")
                    };
                    let Expr::BinaryExpr(predicate) = &filter.predicate else {
                        panic!("expected equality")
                    };
                    let Expr::Cast(compared) = predicate.left.as_ref() else {
                        panic!("expected final string cast")
                    };
                    assert_eq!(compared.field.data_type(), &to);
                    assert_eq!(predicate.right.as_ref(), &outer);
                    let LogicalPlan::Projection(projection) = filter.input.as_ref() else {
                        panic!("expected private projection")
                    };
                    assert_eq!(projection.expr.len(), 2);
                    assert_eq!(projection.expr[0], Expr::Column(column));
                    let Expr::Alias(key) = &projection.expr[1] else {
                        panic!("expected private key")
                    };
                    assert!(key.name.starts_with(OPTIMIZER_CORRELATION_KEY_PREFIX));
                    assert_eq!(key.expr.get_type(input.schema())?, from);
                    assert!(!injective_cast(&from, &to));
                    let physical = create_physical_expr(
                        &key.expr,
                        input.schema(),
                        &ExecutionProps::new(),
                        &PhysicalPlanningContext::default(),
                    )?;
                    let normalized = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
                    assert_eq!(normalized.data_type(), &from);
                    assert!(normalized.is_null(5));
                    match from {
                        DataType::Float32 => {
                            let values = normalized.as_primitive::<Float32Type>();
                            assert_eq!(
                                (values.value(0).to_bits(), values.value(1).to_bits()),
                                (0, 0)
                            );
                            assert_eq!(
                                (values.value(2).to_bits(), values.value(3).to_bits()),
                                (0x7fc0_0000, 0x7fc0_0000)
                            );
                            assert_eq!(values.value(4).to_bits(), 1.25_f32.to_bits());
                            assert_eq!(
                                raw.as_primitive::<Float32Type>().value(0).to_bits(),
                                (-0.0_f32).to_bits()
                            );
                            assert_eq!(
                                raw.as_primitive::<Float32Type>().value(2).to_bits(),
                                0x7f80_0001
                            );
                        }
                        _ => {
                            let values = normalized.as_primitive::<Float64Type>();
                            assert_eq!(
                                (values.value(0).to_bits(), values.value(1).to_bits()),
                                (0, 0)
                            );
                            assert_eq!(
                                (values.value(2).to_bits(), values.value(3).to_bits()),
                                (0x7ff8_0000_0000_0000, 0x7ff8_0000_0000_0000)
                            );
                            assert_eq!(values.value(4).to_bits(), 1.25_f64.to_bits());
                            assert_eq!(
                                raw.as_primitive::<Float64Type>().value(0).to_bits(),
                                (-0.0_f64).to_bits()
                            );
                            assert_eq!(
                                raw.as_primitive::<Float64Type>().value(2).to_bits(),
                                0x7ff0_0000_0000_0001
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }
    #[test]
    fn grouping_before_cast_selects_scalar_and_nested_conversions() {
        let positives = [
            (DataType::Boolean, DataType::Int64),
            (DataType::Int64, DataType::Decimal128(19, 0)),
            (DataType::Decimal128(18, 0), DataType::Int64),
            (DataType::Decimal64(9, 2), DataType::Decimal128(14, 4)),
            (DataType::Date32, DataType::Date64),
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                DataType::Timestamp(TimeUnit::Millisecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (DataType::Date32, DataType::Utf8),
            (DataType::Date64, DataType::Utf8),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, Some("America/New_York".into())),
                DataType::Utf8,
            ),
            (DataType::Duration(TimeUnit::Microsecond), DataType::Utf8),
            (
                DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano),
                DataType::Utf8,
            ),
            (DataType::Int8, DataType::Int16),
            (DataType::Int16, DataType::Int64),
            (DataType::Int32, DataType::Int64),
        ];
        for (from, to) in positives {
            assert!(injective_cast(&from, &to), "{from:?} -> {to:?}");
            let integer_width_change = from.is_integer() && to.is_integer() && from != to;
            let from_field = Arc::new(Field::new("item", from.clone(), true));
            let to_field = Arc::new(Field::new("item", to.clone(), true));
            for (from, to) in [
                (
                    DataType::List(Arc::clone(&from_field)),
                    DataType::List(Arc::clone(&to_field)),
                ),
                (
                    DataType::LargeList(Arc::clone(&from_field)),
                    DataType::LargeList(Arc::clone(&to_field)),
                ),
                (
                    DataType::FixedSizeList(Arc::clone(&from_field), 2),
                    DataType::FixedSizeList(Arc::clone(&to_field), 2),
                ),
                (
                    DataType::Struct(vec![from_field].into()),
                    DataType::Struct(vec![to_field].into()),
                ),
            ] {
                let array = matches!(
                    from,
                    DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
                );
                assert_eq!(
                    injective_cast(&from, &to),
                    !(array && integer_width_change),
                    "{from:?} -> {to:?}"
                );
            }
        }
        let map = |value| {
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Int32, false),
                            Field::new("value", value, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            )
        };
        assert!(injective_cast(&map(DataType::Int32), &map(DataType::Int64)));
    }

    #[test]
    fn grouping_before_cast_keeps_measured_costly_families_computed() {
        for (from, to) in [
            (DataType::Binary, DataType::Utf8),
            (DataType::LargeBinary, DataType::LargeUtf8),
            (DataType::BinaryView, DataType::Utf8View),
            (DataType::Decimal128(19, 0), DataType::Int64),
            (
                DataType::Date32,
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                DataType::Date32,
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            ),
        ] {
            assert!(!injective_cast(&from, &to), "{from:?} -> {to:?}");
            assert!(!injective_cast(
                &DataType::List(Arc::new(Field::new("item", from, true))),
                &DataType::List(Arc::new(Field::new("item", to, true))),
            ));
        }
    }

    #[test]
    fn grouping_before_cast_declines_actual_collisions_and_shape_changes() {
        let negatives = [
            (DataType::Int32, DataType::Float32),
            (DataType::Int64, DataType::Float32),
            (DataType::Int64, DataType::Float64),
            // Floating widening stays computed; string keys have separate top-level handling.
            (DataType::Float32, DataType::Float64),
            (DataType::Float32, DataType::Utf8),
            (DataType::Float64, DataType::Utf8),
            (DataType::Decimal128(10, 2), DataType::Decimal128(10, 1)),
            (DataType::Decimal128(20, 0), DataType::Int64),
            (DataType::Decimal128(10, 1), DataType::Int64),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            // Arrow formats distinct out-of-range durations with the same "<invalid>" spelling.
            (DataType::Time64(TimeUnit::Microsecond), DataType::Utf8),
            (DataType::Time64(TimeUnit::Nanosecond), DataType::Utf8),
            (DataType::Duration(TimeUnit::Second), DataType::Utf8),
            (DataType::Duration(TimeUnit::Millisecond), DataType::Utf8),
        ];
        for (from, to) in negatives {
            assert!(!injective_cast(&from, &to), "{from:?} -> {to:?}");
            assert!(!injective_cast(
                &DataType::List(Arc::new(Field::new("item", from, true))),
                &DataType::List(Arc::new(Field::new("item", to, true))),
            ));
        }
        let field = |name, nullable| Arc::new(Field::new(name, DataType::Int32, nullable));
        assert!(!injective_cast(
            &DataType::List(field("item", true)),
            &DataType::List(field("item", false)),
        ));
        assert!(!injective_cast(
            &DataType::FixedSizeList(field("item", true), 2),
            &DataType::FixedSizeList(field("item", true), 3),
        ));
        assert!(!injective_cast(
            &DataType::Struct(vec![field("a", true)].into()),
            &DataType::Struct(vec![field("b", true)].into()),
        ));
    }
    #[test]
    fn time64_string_formatter_rejects_invalid_times() -> Result<()> {
        for (zero, wrapped) in [
            (
                ScalarValue::Time64Microsecond(Some(0)),
                ScalarValue::Time64Microsecond(Some(4_294_967_296_000_000)),
            ),
            (
                ScalarValue::Time64Nanosecond(Some(0)),
                ScalarValue::Time64Nanosecond(Some(4_294_967_296_000_000_000)),
            ),
        ] {
            assert_eq!(
                zero.cast_to(&DataType::Utf8)?,
                ScalarValue::Utf8(Some("00:00:00".into()))
            );
            assert!(wrapped.cast_to(&DataType::Utf8).is_err());
            assert!(!injective_cast(&zero.data_type(), &DataType::Utf8));
        }
        Ok(())
    }
}
