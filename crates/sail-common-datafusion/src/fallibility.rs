// SPDX-License-Identifier: Apache-2.0

//! Single authoritative fallibility oracle shared by logical and physical optimizers.

use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::expr::{BinaryExpr, HigherOrderFunction, ScalarFunction};
use datafusion_expr::{Expr, ExprSchemable, Operator, ScalarUDFImpl};
use datafusion_physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CaseExpr, CastExpr, Literal, NegativeExpr, TryCastExpr,
};
use datafusion_physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};

use crate::data_type::{
    can_null_safe_cast_to_decimal, data_type_contains_map, decimal_params,
    is_infallible_arrow_cast, is_positive_finite_scalar, is_safe_divisor_scalar, is_zero_scalar,
    unwrap_dictionary_and_ree,
};
use crate::short_circuit::{ShortCircuitBinaryExpr, ShortCircuitCaseExpr};

/// Call-site metadata passed to concrete-UDF fallibility overrides.
pub struct ScalarUdfCall<'a> {
    pub udf: &'a dyn ScalarUDFImpl,
    pub first_arg_dt: Option<&'a DataType>,
    pub arg_count: usize,
    pub second_str_lit: Option<Option<&'a str>>,
    pub last_str_lit: Option<Option<&'a str>>,
}

#[inline]
fn scalar_value_as_str_lit(sv: &ScalarValue) -> Option<Option<&str>> {
    match sv {
        ScalarValue::Utf8(s) | ScalarValue::LargeUtf8(s) | ScalarValue::Utf8View(s) => {
            Some(s.as_deref())
        }
        ScalarValue::Null => Some(None),
        _ => None,
    }
}

#[inline]
fn logical_expr_as_str_lit(expr: &Expr) -> Option<Option<&str>> {
    match GuardExpr::strip_alias(expr) {
        Expr::Literal(sv, _) => scalar_value_as_str_lit(sv),
        _ => None,
    }
}

#[inline]
fn physical_expr_as_str_lit(expr: &Arc<dyn PhysicalExpr>) -> Option<Option<&str>> {
    expr.downcast_ref::<Literal>()
        .and_then(|lit| scalar_value_as_str_lit(lit.value()))
}

/// Returns `true` if the named scalar or higher-order UDF can raise a runtime error on
/// valid-typed inputs under `ansi_mode`.
pub fn scalar_udf_can_fail(name: &str, ansi_mode: bool) -> bool {
    if matches!(
        name,
        "spark_cast"
            | "raise_error"
            | "assert_true"
            | "convert_tz"
            | "convert_tz_lazy"
            | "spark_date"
            | "to_date"
            | "to_timestamp"
            | "spark_timestamp"
            | "spark_timestamp_ntz"
            | "to_time"
            | "spark_make_time"
            | "spark_timestamp_add_interval"
            | "spark_time_add_interval"
            | "spark_time_sub_interval"
            | "spark_date_add_interval"
            | "spark_date_sub_interval"
            | "negate_duration"
            | "spark_time_from_seconds"
            | "spark_time_from_millis"
            | "spark_time_from_micros"
            | "spark_timestamp_seconds"
            | "spark_timestamp_millis"
            | "spark_timestamp_micros"
            | "spark_unix_timestamp"
            | "spark_date_format"
            | "from_unixtime"
            | "timestampdiff"
            | "spark_time_diff"
            | "date_trunc"
            | "spark_time_trunc"
            | "months_between"
            | "spark_next_day"
            | "spark_sequence"
            | "spark_sequence_lazy"
            | "make_timestamp"
            | "make_timestamp_ltz"
            | "make_timestamp_ntz"
            | "try_make_timestamp_ltz"
            | "make_date"
            | "from_json"
            | "from_csv"
            | "from_xml"
            | "parse_json"
            | "variant_get"
            | "spark_cast_to_variant"
            | "spark_float_to_decimal"
            | "spark_cast_string_to_int32"
            | "spark_year_month_interval"
            | "spark_day_time_interval"
            | "spark_calendar_interval"
            | "element_at"
            | "spark_array_element"
            | "spark_map_element"
            | "spark_div"
            | "spark_aes_encrypt"
            | "spark_aes_decrypt"
            | "to_number"
            | "spark_to_char"
            | "map_from_arrays"
            | "map_from_entries"
            | "str_to_map"
            | "transform_keys"
            | "window_buckets"
            | "uuid_cast"
    ) {
        return true;
    }
    ansi_mode
        && matches!(
            name,
            "spark_abs"
                | "abs"
                | "negative"
                | "pmod"
                | "spark_ceil"
                | "ceil"
                | "spark_floor"
                | "floor"
                | "spark_bin"
                | "bin"
        )
}

#[inline]
pub fn negate_type_can_fail(dt: &DataType) -> bool {
    !matches!(
        unwrap_dictionary_and_ree(dt),
        DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Null
    )
}

#[inline]
pub fn abs_type_can_fail(dt: &DataType) -> bool {
    !matches!(
        unwrap_dictionary_and_ree(dt),
        DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Null
    )
}

#[inline]
fn scalar_udf_can_fail_with_arg(
    name: &str,
    first_arg_dt: Option<&DataType>,
    ansi_mode: bool,
) -> bool {
    if matches!(name, "abs" | "spark_abs") {
        return ansi_mode && first_arg_dt.is_none_or(abs_type_can_fail);
    }
    if name == "negative" {
        return ansi_mode && first_arg_dt.is_none_or(negate_type_can_fail);
    }
    scalar_udf_can_fail(name, ansi_mode)
}

#[inline]
fn builtin_udf_can_fail(call: &ScalarUdfCall<'_>, name: &str, ansi_mode: bool) -> bool {
    let any: &dyn std::any::Any = call.udf;
    if let Some(u) = any.downcast_ref::<crate::uuid::UuidCast>() {
        return !u.safe() || data_type_contains_map(u.target().data_type());
    }
    scalar_udf_can_fail_with_arg(name, call.first_arg_dt, ansi_mode)
}

#[inline]
fn is_interval_or_duration(dt: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(dt),
        DataType::Interval(_) | DataType::Duration(_)
    )
}

#[inline]
fn divisor_type_allows_nonzero_only(dt: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(dt),
        DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

#[inline]
fn is_lossless_nonzero_cast_to_float64(src_dt: &DataType, dst_dt: &DataType) -> bool {
    matches!(unwrap_dictionary_and_ree(dst_dt), DataType::Float64)
        && matches!(
            unwrap_dictionary_and_ree(src_dt),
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
                | DataType::Float64
        )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DivisorSafety {
    Unknown,
    NonZero,
    Safe,
}

impl DivisorSafety {
    #[inline]
    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Safe, _) | (_, Self::Safe) => Self::Safe,
            (Self::NonZero, _) | (_, Self::NonZero) => Self::NonZero,
            (Self::Unknown, Self::Unknown) => Self::Unknown,
        }
    }
}

#[inline]
fn literal_eq_divisor_safety(sv: &ScalarValue) -> DivisorSafety {
    if is_safe_divisor_scalar(sv) {
        DivisorSafety::Safe
    } else if matches!(
        sv,
        ScalarValue::Int8(Some(-1))
            | ScalarValue::Int16(Some(-1))
            | ScalarValue::Int32(Some(-1))
            | ScalarValue::Int64(Some(-1))
    ) {
        DivisorSafety::NonZero
    } else {
        DivisorSafety::Unknown
    }
}

trait GuardExpr<'a>: Copy + PartialEq {
    fn as_binary(self) -> Option<(Self, Operator, Self)>;
    fn as_literal(self) -> Option<&'a ScalarValue>;
    fn strip_alias(self) -> Self;
    fn is_volatile(self) -> bool;
}

trait FallibilityExpr<'a, S: Copy>: GuardExpr<'a> {
    fn as_cast(self) -> Option<(Self, &'a DataType)>;
    fn expr_type(self, schema: S) -> Option<DataType>;
    fn case_else_if_all_unreachable(self, guard: &CaseGuard<Self>) -> Option<Self>;
    fn any_in_case<P>(
        self,
        guard: &mut CaseGuard<Self>,
        check_conditions: bool,
        pred: &mut P,
    ) -> Option<bool>
    where
        P: FnMut(Self, &mut CaseGuard<Self>) -> bool;
    fn non_special_node_or_child_fails<F, P>(
        self,
        schema: S,
        ansi_mode: bool,
        udf_override: &F,
        guard: &mut CaseGuard<Self>,
        pred: &mut P,
    ) -> bool
    where
        F: Fn(&ScalarUdfCall<'_>) -> Option<bool>,
        P: FnMut(Self, &mut CaseGuard<Self>) -> bool;
}

impl<'a> GuardExpr<'a> for &'a Expr {
    fn as_binary(self) -> Option<(Self, Operator, Self)> {
        match self.strip_alias() {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                Some((left.as_ref(), *op, right.as_ref()))
            }
            _ => None,
        }
    }

    fn as_literal(self) -> Option<&'a ScalarValue> {
        match self.strip_alias() {
            Expr::Literal(sv, _) => Some(sv),
            _ => None,
        }
    }

    fn strip_alias(self) -> Self {
        let mut cur = self;
        while let Expr::Alias(alias) = cur {
            cur = alias.expr.as_ref();
        }
        cur
    }

    fn is_volatile(self) -> bool {
        Expr::is_volatile(self)
    }
}

impl<'a, 's> FallibilityExpr<'a, Option<&'s DFSchema>> for &'a Expr {
    fn as_cast(self) -> Option<(Self, &'a DataType)> {
        match self {
            Expr::Cast(cast) => Some((cast.expr.as_ref(), cast.field.data_type())),
            _ => None,
        }
    }

    fn expr_type(self, schema: Option<&'s DFSchema>) -> Option<DataType> {
        schema.and_then(|s| self.get_type(s).ok())
    }

    fn case_else_if_all_unreachable(self, guard: &CaseGuard<Self>) -> Option<Self> {
        let Expr::Case(case) = self else {
            return None;
        };
        let else_expr = case.else_expr.as_deref()?;
        let all_unreachable = case
            .when_then_expr
            .iter()
            .all(|(when, _)| match &case.expr {
                None => guard.expr_is_provably_not_true(when.as_ref()),
                Some(base) => guard.eq_pair_is_provably_not_true(base.as_ref(), when.as_ref()),
            });
        all_unreachable.then_some(else_expr)
    }

    fn any_in_case<P>(
        self,
        guard: &mut CaseGuard<Self>,
        check_conditions: bool,
        pred: &mut P,
    ) -> Option<bool>
    where
        P: FnMut(Self, &mut CaseGuard<Self>) -> bool,
    {
        let Expr::Case(case) = self else {
            return None;
        };
        Some(
            guard.eval_case(
                case.expr.as_deref(),
                case.when_then_expr
                    .iter()
                    .map(|(w, t)| (w.as_ref(), t.as_ref())),
                case.else_expr.as_deref(),
                check_conditions,
                pred,
            ),
        )
    }

    fn non_special_node_or_child_fails<F, P>(
        self,
        schema: Option<&'s DFSchema>,
        ansi_mode: bool,
        udf_override: &F,
        guard: &mut CaseGuard<Self>,
        pred: &mut P,
    ) -> bool
    where
        F: Fn(&ScalarUdfCall<'_>) -> Option<bool>,
        P: FnMut(Self, &mut CaseGuard<Self>) -> bool,
    {
        let self_can_fail = match self {
            Expr::ScalarFunction(ScalarFunction { func, args }) => {
                let first_arg_dt =
                    schema.and_then(|s| args.first().and_then(|a| a.get_type(s).ok()));
                let call = ScalarUdfCall {
                    udf: func.inner().as_ref(),
                    first_arg_dt: first_arg_dt.as_ref(),
                    arg_count: args.len(),
                    second_str_lit: args.get(1).and_then(logical_expr_as_str_lit),
                    last_str_lit: args.last().and_then(logical_expr_as_str_lit),
                };
                udf_override(&call)
                    .unwrap_or_else(|| builtin_udf_can_fail(&call, func.name(), ansi_mode))
            }
            Expr::HigherOrderFunction(HigherOrderFunction { func, .. }) => {
                scalar_udf_can_fail(func.name(), ansi_mode)
            }
            Expr::TryCast(try_cast) => data_type_contains_map(try_cast.field.data_type()),
            Expr::Negative(inner) => schema
                .and_then(|s| inner.get_type(s).ok())
                .is_none_or(|dt| negate_type_can_fail(&dt)),
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Plus | Operator::Minus | Operator::Multiply,
                right,
            }) => schema.is_none_or(|s| {
                left.get_type(s)
                    .ok()
                    .is_none_or(|dt| is_interval_or_duration(&dt))
                    || right
                        .get_type(s)
                        .ok()
                        .is_none_or(|dt| is_interval_or_duration(&dt))
            }),
            _ => false,
        };
        if self_can_fail {
            return true;
        }
        let mut child_failed = false;
        let apply_res = self.apply_children(|child| {
            if pred(child, guard) {
                child_failed = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        });
        apply_res.is_err() || child_failed
    }
}

fn physical_expr_is_volatile(expr: &dyn PhysicalExpr) -> bool {
    if expr.is_volatile_node() {
        return true;
    }
    expr.children()
        .into_iter()
        .any(|child| physical_expr_is_volatile(child.as_ref()))
}

impl<'a> GuardExpr<'a> for &'a dyn PhysicalExpr {
    fn as_binary(self) -> Option<(Self, Operator, Self)> {
        if let Some(b) = self.downcast_ref::<PhysicalBinaryExpr>() {
            Some((b.left().as_ref(), *b.op(), b.right().as_ref()))
        } else {
            self.downcast_ref::<ShortCircuitBinaryExpr>()
                .map(|b| (b.left().as_ref(), b.op(), b.right().as_ref()))
        }
    }

    fn as_literal(self) -> Option<&'a ScalarValue> {
        self.downcast_ref::<Literal>().map(Literal::value)
    }

    fn strip_alias(self) -> Self {
        self
    }

    fn is_volatile(self) -> bool {
        physical_expr_is_volatile(self)
    }
}

impl<'a, 's> FallibilityExpr<'a, &'s Schema> for &'a dyn PhysicalExpr {
    fn as_cast(self) -> Option<(Self, &'a DataType)> {
        self.downcast_ref::<CastExpr>()
            .map(|c| (c.expr().as_ref(), c.cast_type()))
    }

    fn expr_type(self, schema: &'s Schema) -> Option<DataType> {
        self.data_type(schema).ok()
    }

    fn case_else_if_all_unreachable(self, guard: &CaseGuard<Self>) -> Option<Self> {
        let case = self.downcast_ref::<CaseExpr>().or_else(|| {
            self.downcast_ref::<ShortCircuitCaseExpr>()
                .map(|c| c.inner().as_ref())
        })?;
        let else_expr = case.else_expr()?.as_ref();
        let all_unreachable = case
            .when_then_expr()
            .iter()
            .all(|(when, _)| match case.expr() {
                None => guard.expr_is_provably_not_true(when.as_ref()),
                Some(base) => guard.eq_pair_is_provably_not_true(base.as_ref(), when.as_ref()),
            });
        all_unreachable.then_some(else_expr)
    }

    fn any_in_case<P>(
        self,
        guard: &mut CaseGuard<Self>,
        check_conditions: bool,
        pred: &mut P,
    ) -> Option<bool>
    where
        P: FnMut(Self, &mut CaseGuard<Self>) -> bool,
    {
        let case = self.downcast_ref::<CaseExpr>().or_else(|| {
            self.downcast_ref::<ShortCircuitCaseExpr>()
                .map(|c| c.inner().as_ref())
        })?;
        Some(
            guard.eval_case(
                case.expr().map(Arc::as_ref),
                case.when_then_expr()
                    .iter()
                    .map(|(w, t)| (w.as_ref(), t.as_ref())),
                case.else_expr().map(Arc::as_ref),
                check_conditions,
                pred,
            ),
        )
    }

    fn non_special_node_or_child_fails<F, P>(
        self,
        schema: &'s Schema,
        ansi_mode: bool,
        udf_override: &F,
        guard: &mut CaseGuard<Self>,
        pred: &mut P,
    ) -> bool
    where
        F: Fn(&ScalarUdfCall<'_>) -> Option<bool>,
        P: FnMut(Self, &mut CaseGuard<Self>) -> bool,
    {
        if physical_expr_node_can_fail_with(self, schema, ansi_mode, udf_override) {
            return true;
        }
        self.children()
            .into_iter()
            .any(|child| pred(child.as_ref(), guard))
    }
}

struct CaseGuard<E> {
    known_true: Vec<E>,
    known_not_true: Vec<E>,
    known_eq_true: Vec<(E, E)>,
    known_eq_not_true: Vec<(E, E)>,
}

impl<E> CaseGuard<E> {
    fn new() -> Self {
        Self {
            known_true: Vec::new(),
            known_not_true: Vec::new(),
            known_eq_true: Vec::new(),
            known_eq_not_true: Vec::new(),
        }
    }
}

impl<'a, E: GuardExpr<'a>> CaseGuard<E> {
    fn push_true_conjuncts(&mut self, expr: E) {
        if expr.is_volatile() {
            return;
        }
        let expr = expr.strip_alias();
        if let Some((left, Operator::And, right)) = expr.as_binary() {
            self.push_true_conjuncts(left);
            self.push_true_conjuncts(right);
        } else {
            self.known_true.push(expr);
        }
    }

    fn push_not_true(&mut self, expr: E) {
        if !expr.is_volatile() {
            self.known_not_true.push(expr.strip_alias());
        }
    }

    fn push_eq_true(&mut self, base: E, val: E) {
        if !base.is_volatile() && !val.is_volatile() {
            self.known_eq_true
                .push((base.strip_alias(), val.strip_alias()));
        }
    }

    fn push_eq_not_true(&mut self, base: E, val: E) {
        if !base.is_volatile() && !val.is_volatile() {
            self.known_eq_not_true
                .push((base.strip_alias(), val.strip_alias()));
        }
    }

    fn eval_case<I, P>(
        &mut self,
        base: Option<E>,
        when_then: I,
        else_expr: Option<E>,
        check_conditions: bool,
        mut pred: P,
    ) -> bool
    where
        I: IntoIterator<Item = (E, E)>,
        P: FnMut(E, &mut Self) -> bool,
    {
        if check_conditions
            && let Some(base_expr) = base
            && pred(base_expr, self)
        {
            return true;
        }
        let base_true = self.known_true.len();
        let base_not_true = self.known_not_true.len();
        let base_eq_true = self.known_eq_true.len();
        let base_eq_not_true = self.known_eq_not_true.len();
        let mut matched = false;
        for (when, then) in when_then {
            if check_conditions && pred(when, self) {
                matched = true;
                break;
            }
            let unreachable = match base {
                None => self.expr_is_provably_not_true(when),
                Some(base_expr) => self.eq_pair_is_provably_not_true(base_expr, when),
            };
            if !unreachable {
                let branch_true = self.known_true.len();
                let branch_eq_true = self.known_eq_true.len();
                match base {
                    None => self.push_true_conjuncts(when),
                    Some(base_expr) => self.push_eq_true(base_expr, when),
                }
                let then_matched = pred(then, self);
                self.known_true.truncate(branch_true);
                self.known_eq_true.truncate(branch_eq_true);
                if then_matched {
                    matched = true;
                    break;
                }
            }
            match base {
                None => self.push_not_true(when),
                Some(base_expr) => self.push_eq_not_true(base_expr, when),
            }
        }
        if !matched
            && let Some(else_branch) = else_expr
            && pred(else_branch, self)
        {
            matched = true;
        }
        self.known_true.truncate(base_true);
        self.known_not_true.truncate(base_not_true);
        self.known_eq_true.truncate(base_eq_true);
        self.known_eq_not_true.truncate(base_eq_not_true);
        matched
    }

    fn divisor_safety(&self, target: E) -> DivisorSafety {
        let target = target.strip_alias();
        let mut safety = DivisorSafety::Unknown;

        for &cond in &self.known_true {
            let Some((left, op, right)) = cond.as_binary() else {
                continue;
            };
            let (left, right) = (left.strip_alias(), right.strip_alias());
            let found = match op {
                Operator::Gt
                    if left == target && right.as_literal().is_some_and(is_zero_scalar) =>
                {
                    DivisorSafety::Safe
                }
                Operator::Lt
                    if right == target && left.as_literal().is_some_and(is_zero_scalar) =>
                {
                    DivisorSafety::Safe
                }
                Operator::GtEq
                    if left == target
                        && right.as_literal().is_some_and(is_positive_finite_scalar) =>
                {
                    DivisorSafety::Safe
                }
                Operator::LtEq
                    if right == target
                        && left.as_literal().is_some_and(is_positive_finite_scalar) =>
                {
                    DivisorSafety::Safe
                }
                Operator::Lt
                    if left == target && right.as_literal().is_some_and(is_zero_scalar) =>
                {
                    DivisorSafety::NonZero
                }
                Operator::Gt
                    if right == target && left.as_literal().is_some_and(is_zero_scalar) =>
                {
                    DivisorSafety::NonZero
                }
                Operator::NotEq
                    if (left == target && right.as_literal().is_some_and(is_zero_scalar))
                        || (right == target && left.as_literal().is_some_and(is_zero_scalar)) =>
                {
                    DivisorSafety::NonZero
                }
                Operator::Eq if left == target => right
                    .as_literal()
                    .map_or(DivisorSafety::Unknown, literal_eq_divisor_safety),
                Operator::Eq if right == target => left
                    .as_literal()
                    .map_or(DivisorSafety::Unknown, literal_eq_divisor_safety),
                _ => DivisorSafety::Unknown,
            };
            safety = safety.merge(found);
            if safety == DivisorSafety::Safe {
                return safety;
            }
        }

        for &(base, val) in &self.known_eq_true {
            if base == target {
                let found = val
                    .as_literal()
                    .map_or(DivisorSafety::Unknown, literal_eq_divisor_safety);
                safety = safety.merge(found);
                if safety == DivisorSafety::Safe {
                    return safety;
                }
            }
        }

        for &cond in &self.known_not_true {
            let Some((left, op, right)) = cond.as_binary() else {
                continue;
            };
            let (left, right) = (left.strip_alias(), right.strip_alias());
            if op == Operator::Eq
                && ((left == target && right.as_literal().is_some_and(is_zero_scalar))
                    || (right == target && left.as_literal().is_some_and(is_zero_scalar)))
            {
                safety = safety.merge(DivisorSafety::NonZero);
            }
        }

        for &(base, val) in &self.known_eq_not_true {
            if base == target && val.as_literal().is_some_and(is_zero_scalar) {
                safety = safety.merge(DivisorSafety::NonZero);
            }
        }

        safety
    }

    fn expr_is_provably_not_true(&self, expr: E) -> bool {
        let expr = expr.strip_alias();
        if self.known_not_true.contains(&expr) {
            return true;
        }
        if let Some((left, Operator::Eq, right)) = expr.as_binary() {
            let (left, right) = (left.strip_alias(), right.strip_alias());
            return (right.as_literal().is_some_and(is_zero_scalar)
                && self.divisor_safety(left) != DivisorSafety::Unknown)
                || (left.as_literal().is_some_and(is_zero_scalar)
                    && self.divisor_safety(right) != DivisorSafety::Unknown);
        }
        false
    }

    fn eq_pair_is_provably_not_true(&self, base: E, val: E) -> bool {
        let (base, val) = (base.strip_alias(), val.strip_alias());
        if self.known_eq_not_true.contains(&(base, val)) {
            return true;
        }
        val.as_literal().is_some_and(is_zero_scalar)
            && self.divisor_safety(base) != DivisorSafety::Unknown
    }
}

fn unwrap_guarded_divisor<'a, S: Copy, E: FallibilityExpr<'a, S>>(
    mut expr: E,
    schema: S,
    guard: &CaseGuard<E>,
) -> E {
    loop {
        expr = expr.strip_alias();
        if let Some((inner, dst_dt)) = expr.as_cast()
            && inner
                .expr_type(schema)
                .is_some_and(|src_dt| is_lossless_nonzero_cast_to_float64(&src_dt, dst_dt))
        {
            expr = inner;
            continue;
        }
        if let Some(else_expr) = expr.case_else_if_all_unreachable(guard) {
            expr = else_expr;
            continue;
        }
        break;
    }
    expr
}

fn float64_cast_int_source_type<'a, S: Copy, E: FallibilityExpr<'a, S>>(
    expr: E,
    schema: S,
) -> Option<DataType> {
    let (inner, dst_dt) = expr.strip_alias().as_cast()?;
    if !matches!(unwrap_dictionary_and_ree(dst_dt), DataType::Float64) {
        return None;
    }
    let src_dt = inner.expr_type(schema)?;
    let leaf = unwrap_dictionary_and_ree(&src_dt);
    leaf.is_integer().then(|| leaf.clone())
}

/// Returns `true` when `expr` (a `Float64` expression) is provably finite and bounded within the
/// range of `Decimal*(dst_p, dst_s)`, such as an exact integer quotient with a proven non-zero
/// integer divisor (`|num / denom| <= |num|`).
fn expr_fits_decimal_infallibly<'a, S: Copy, E: FallibilityExpr<'a, S>>(
    expr: E,
    dst_p: u8,
    dst_s: i8,
    schema: S,
    guard: &mut CaseGuard<E>,
) -> bool {
    let expr = expr.strip_alias();
    if expr.as_literal().is_some_and(ScalarValue::is_null) {
        return true;
    }
    if let Some(any_failed) = expr.any_in_case(guard, false, &mut |branch, g| {
        !expr_fits_decimal_infallibly(branch, dst_p, dst_s, schema, g)
    }) {
        return !any_failed;
    }
    if let Some((left, Operator::Divide, right)) = expr.as_binary() {
        let Some(num_dt) = float64_cast_int_source_type(left, schema) else {
            return false;
        };
        if !can_null_safe_cast_to_decimal(&num_dt, dst_p, dst_s) {
            return false;
        }
        let eff_right = unwrap_guarded_divisor(right, schema, guard);
        let Some(denom_dt) = eff_right.expr_type(schema) else {
            return false;
        };
        if !unwrap_dictionary_and_ree(&denom_dt).is_integer() {
            return false;
        }
        return eff_right.as_literal().is_some_and(is_safe_divisor_scalar)
            || guard.divisor_safety(eff_right) != DivisorSafety::Unknown;
    }
    false
}

fn expr_can_fail_rec<'a, S: Copy, E: FallibilityExpr<'a, S>, F>(
    expr: E,
    schema: S,
    ansi_mode: bool,
    udf_override: &F,
    guard: &mut CaseGuard<E>,
) -> bool
where
    F: Fn(&ScalarUdfCall<'_>) -> Option<bool>,
{
    let expr = expr.strip_alias();
    if let Some(case_failed) = expr.any_in_case(guard, true, &mut |sub, g| {
        expr_can_fail_rec(sub, schema, ansi_mode, udf_override, g)
    }) {
        return case_failed;
    }
    if let Some((inner, dst_dt)) = expr.as_cast() {
        let cast_can_fail = data_type_contains_map(dst_dt)
            || inner.expr_type(schema).is_none_or(|src_dt| {
                !is_infallible_arrow_cast(&src_dt, dst_dt)
                    && !(matches!(unwrap_dictionary_and_ree(&src_dt), DataType::Float64)
                        && decimal_params(dst_dt).is_some_and(|(dp, ds)| {
                            expr_fits_decimal_infallibly(inner, dp, ds, schema, guard)
                        }))
            });
        return cast_can_fail || expr_can_fail_rec(inner, schema, ansi_mode, udf_override, guard);
    }
    if let Some((left, Operator::Divide | Operator::Modulo, right)) = expr.as_binary() {
        let eff_right = unwrap_guarded_divisor(right, schema, guard);
        let divisor_safe = eff_right.as_literal().is_some_and(is_safe_divisor_scalar)
            || match guard.divisor_safety(eff_right) {
                DivisorSafety::Safe => true,
                DivisorSafety::NonZero => right
                    .expr_type(schema)
                    .is_some_and(|dt| divisor_type_allows_nonzero_only(&dt)),
                DivisorSafety::Unknown => false,
            };
        return !divisor_safe
            || expr_can_fail_rec(left, schema, ansi_mode, udf_override, guard)
            || expr_can_fail_rec(right, schema, ansi_mode, udf_override, guard);
    }
    expr.non_special_node_or_child_fails(schema, ansi_mode, udf_override, guard, &mut |child, g| {
        expr_can_fail_rec(child, schema, ansi_mode, udf_override, g)
    })
}

/// Returns `true` when evaluating logical `expr` can raise a runtime error.
///
/// `udf_override` allows crates that depend on `sail-function` to inspect concrete UDF
/// implementations (such as `SparkCast` input-type-aware fallibility or per-instance
/// `ansi_mode()` flags) before falling back to [`scalar_udf_can_fail`].
pub fn logical_expr_can_fail_with<F>(
    expr: &Expr,
    schema: Option<&DFSchema>,
    ansi_mode: bool,
    udf_override: F,
) -> bool
where
    F: Fn(&ScalarUdfCall<'_>) -> Option<bool>,
{
    let mut guard = CaseGuard::new();
    expr_can_fail_rec(expr, schema, ansi_mode, &udf_override, &mut guard)
}

/// Returns `true` when evaluating the single physical expression node `node` (without recursing
/// into children and without checking volatility) can raise a runtime error under `ansi_mode`.
pub fn physical_expr_node_can_fail_with<F>(
    node: &dyn PhysicalExpr,
    schema: &Schema,
    ansi_mode: bool,
    udf_override: F,
) -> bool
where
    F: Fn(&ScalarUdfCall<'_>) -> Option<bool>,
{
    if let Some(func) = node.downcast_ref::<ScalarFunctionExpr>() {
        let args = func.args();
        let first_arg_dt = args.first().and_then(|a| a.data_type(schema).ok());
        let call = ScalarUdfCall {
            udf: func.fun().inner().as_ref(),
            first_arg_dt: first_arg_dt.as_ref(),
            arg_count: args.len(),
            second_str_lit: args.get(1).and_then(physical_expr_as_str_lit),
            last_str_lit: args.last().and_then(physical_expr_as_str_lit),
        };
        return udf_override(&call)
            .unwrap_or_else(|| builtin_udf_can_fail(&call, func.name(), ansi_mode));
    }
    if let Some(hof) = node.downcast_ref::<HigherOrderFunctionExpr>() {
        return scalar_udf_can_fail(hof.name(), ansi_mode);
    }
    if let Some(cast) = node.downcast_ref::<CastExpr>() {
        if data_type_contains_map(cast.cast_type()) {
            return true;
        }
        return cast.expr().data_type(schema).map_or(true, |src_dt| {
            !is_infallible_arrow_cast(&src_dt, cast.cast_type())
        });
    }
    if let Some(try_cast) = node.downcast_ref::<TryCastExpr>() {
        return data_type_contains_map(try_cast.cast_type());
    }
    if let Some(neg) = node.downcast_ref::<NegativeExpr>() {
        return neg
            .arg()
            .data_type(schema)
            .map_or(true, |dt| negate_type_can_fail(&dt));
    }
    if let Some(binary) = node.downcast_ref::<PhysicalBinaryExpr>() {
        return match binary.op() {
            Operator::Divide | Operator::Modulo => !binary
                .right()
                .downcast_ref::<Literal>()
                .is_some_and(|lit| is_safe_divisor_scalar(lit.value())),
            Operator::Plus | Operator::Minus | Operator::Multiply => {
                binary
                    .left()
                    .data_type(schema)
                    .ok()
                    .is_none_or(|dt| is_interval_or_duration(&dt))
                    || binary
                        .right()
                        .data_type(schema)
                        .ok()
                        .is_none_or(|dt| is_interval_or_duration(&dt))
            }
            _ => false,
        };
    }
    false
}

/// Returns `true` when evaluating physical `expr` can raise a runtime error under `ansi_mode`
/// (without checking volatility).
pub fn physical_expr_can_fail_with<F>(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    udf_override: F,
) -> bool
where
    F: Fn(&ScalarUdfCall<'_>) -> Option<bool>,
{
    let mut guard = CaseGuard::new();
    expr_can_fail_rec(expr.as_ref(), schema, ansi_mode, &udf_override, &mut guard)
}

/// Returns `true` when evaluating physical `expr` is volatile or can raise a runtime error.
pub fn physical_expr_is_volatile_or_can_fail_with<F>(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    udf_override: F,
) -> bool
where
    F: Fn(&ScalarUdfCall<'_>) -> Option<bool>,
{
    physical_expr_is_volatile(expr.as_ref())
        || physical_expr_can_fail_with(expr, schema, ansi_mode, udf_override)
}
