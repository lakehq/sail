// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::functions::core::nullif::NullIfFunc;
use datafusion::functions::math::factorial::FactorialFunc;
use datafusion::functions::string::chr::ChrFunc;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CaseExpr as PhysicalCaseExpr, CastExpr as PhysicalCastExpr,
    Column as PhysicalColumn, Literal as PhysicalLiteral, NegativeExpr as PhysicalNegativeExpr,
    NotExpr as PhysicalNotExpr, TryCastExpr as PhysicalTryCastExpr,
};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{BinaryExpr, Case, Cast, HigherOrderFunction, ScalarFunction};
use datafusion_expr::{
    Expr, ExprSchemable, HigherOrderUDF, HigherOrderUDFImpl, Operator, ScalarUDF, ScalarUDFImpl,
    Volatility,
};

use crate::data_type::{
    CastSemantics, is_positive_finite_scalar, is_safe_divisor_scalar, is_zero_scalar,
    unwrap_dictionary_and_ree,
};
use crate::input_file::{InputFileBlockLengthFunc, InputFileBlockStartFunc};
use crate::udf::{MetadataPreservingScalarUdf, PreserveTypeMetadataUdf, SailBarrier};
use crate::uuid::UuidCast;

/// Call-site argument metadata passed to [`SailScalarUdfFallibility::can_fail`].
pub struct ScalarUdfFallibilityArgs<'a> {
    pub arg_types: &'a [DataType],
    pub arg_nullable: &'a [bool],
    pub scalar_args: &'a [Option<&'a ScalarValue>],
    pub return_field: Option<&'a Field>,
    pub ansi_mode: bool,
}

/// Trait implemented by Sail scalar UDFs to classify runtime fallibility without string matching.
pub trait SailScalarUdfFallibility: ScalarUDFImpl {
    /// Returns `true` when evaluating this UDF on row values matching `args` can raise an error.
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool;
}

/// Trait implemented by Sail higher-order UDFs to classify runtime fallibility without string matching.
pub trait SailHigherOrderUdfFallibility: HigherOrderUDFImpl {
    /// Returns `true` when evaluating the higher-order shell itself can raise an error.
    fn can_fail(&self, ansi_mode: bool) -> bool;
}

pub type UdfFallibilityOverride = fn(&ScalarUDF, &ScalarUdfFallibilityArgs<'_>) -> Option<bool>;

pub type HigherOrderUdfFallibilityOverride = fn(&HigherOrderUDF, bool) -> Option<bool>;

#[derive(Clone, Copy, Default)]
pub struct FallibilityOverrides {
    pub scalar_udf: Option<UdfFallibilityOverride>,
    pub higher_order_udf: Option<HigherOrderUdfFallibilityOverride>,
}

pub type LogicalColumnResolver<'a> = &'a dyn Fn(&Column) -> Option<(&'a Expr, &'a DFSchema)>;

pub type PhysicalColumnResolver<'a> =
    &'a dyn Fn(usize) -> Option<(&'a Arc<dyn PhysicalExpr>, &'a Schema)>;

fn peel_udf_wrappers(mut udf: &ScalarUDF) -> &ScalarUDF {
    while let Some(wrapper) = udf.inner().downcast_ref::<MetadataPreservingScalarUdf>() {
        udf = wrapper.inner_udf().as_ref();
    }
    udf
}

fn is_comparison_op(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

fn is_implicit_float_decimal_comparison_cast(src_dt: &DataType, dst_dt: &DataType) -> bool {
    matches!(
        (
            unwrap_dictionary_and_ree(src_dt),
            unwrap_dictionary_and_ree(dst_dt)
        ),
        (
            DataType::Float32,
            DataType::Decimal128(14, 7) | DataType::Decimal128(30, 15)
        ) | (DataType::Float64, DataType::Decimal128(30, 15))
    )
}

fn decimal_precision_scale(dt: &DataType) -> Option<(u8, i8)> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Some((*p, *s)),
        _ => None,
    }
}

fn primitive_max_digits(dt: &DataType) -> Option<(i32, i32)> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Boolean => Some((1, 0)),
        DataType::Int8 | DataType::UInt8 => Some((3, 0)),
        DataType::Int16 | DataType::UInt16 => Some((5, 0)),
        DataType::Int32 | DataType::UInt32 => Some((10, 0)),
        DataType::Int64 => Some((19, 0)),
        DataType::UInt64 => Some((20, 0)),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Some((i32::from(*p) - i32::from(*s), i32::from(*s).max(0))),
        _ => None,
    }
}

fn is_negative_finite_scalar(scalar: &ScalarValue) -> bool {
    use arrow::datatypes::i256;
    match scalar {
        ScalarValue::Int8(Some(v)) => *v < 0,
        ScalarValue::Int16(Some(v)) => *v < 0,
        ScalarValue::Int32(Some(v)) => *v < 0,
        ScalarValue::Int64(Some(v)) => *v < 0,
        ScalarValue::Decimal32(Some(v), _, _) => *v < 0,
        ScalarValue::Decimal64(Some(v), _, _) => *v < 0,
        ScalarValue::Decimal128(Some(v), _, _) => *v < 0,
        ScalarValue::Decimal256(Some(v), _, _) => *v < i256::ZERO,
        ScalarValue::Float16(Some(v)) => {
            let f = v.to_f32();
            f.is_finite() && f < 0.0
        }
        ScalarValue::Float32(Some(v)) => v.is_finite() && *v < 0.0,
        ScalarValue::Float64(Some(v)) => v.is_finite() && *v < 0.0,
        _ => false,
    }
}

fn is_non_negative_finite_scalar(scalar: &ScalarValue) -> bool {
    is_zero_scalar(scalar) || is_positive_finite_scalar(scalar)
}

fn is_non_positive_finite_scalar(scalar: &ScalarValue) -> bool {
    is_zero_scalar(scalar) || is_negative_finite_scalar(scalar)
}

fn is_lossless_numeric_guard_cast(src_dt: &DataType, dst_dt: &DataType) -> bool {
    let s = unwrap_dictionary_and_ree(src_dt);
    let d = unwrap_dictionary_and_ree(dst_dt);
    if s == d {
        return true;
    }
    if let (Some((si, sf)), Some((di, df))) = (primitive_max_digits(s), primitive_max_digits(d)) {
        return di >= si && df >= sf && (d.is_floating() || !s.is_unsigned_integer() || di > si);
    }
    matches!(
        (s, d),
        (
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::Float16
                | DataType::Float32,
            DataType::Float64
        ) | (
            DataType::Int8
                | DataType::Int16
                | DataType::UInt8
                | DataType::UInt16
                | DataType::Float16,
            DataType::Float32
        )
    )
}

// ============================================================================
// Unified Monomorphized Fallibility Traversal (`Expr` & `Arc<dyn PhysicalExpr>`)
// ============================================================================

#[derive(Clone, Debug)]
enum GuardKind<N> {
    NonZero(N),
    Positive(N),
    Negative(N),
}

struct CastView<'a, N> {
    inner: &'a N,
    target_field: Arc<Field>,
    safe: bool,
}

enum CaseBranches<'a, N> {
    Boxed(&'a [(Box<N>, Box<N>)]),
    Direct(&'a [(N, N)]),
}

struct CaseBranchesIter<'a, N> {
    branches: CaseBranches<'a, N>,
    idx: usize,
}

impl<'a, N> Iterator for CaseBranchesIter<'a, N> {
    type Item = (&'a N, &'a N);

    fn next(&mut self) -> Option<Self::Item> {
        let i = self.idx;
        self.idx += 1;
        match self.branches {
            CaseBranches::Boxed(slice) => slice.get(i).map(|(w, t)| (w.as_ref(), t.as_ref())),
            CaseBranches::Direct(slice) => slice.get(i).map(|(w, t)| (w, t)),
        }
    }
}

struct CaseView<'a, N> {
    base: Option<&'a N>,
    branches: CaseBranchesIter<'a, N>,
    else_expr: Option<&'a N>,
}

struct ScalarUdfView<'a, N> {
    func: &'a ScalarUDF,
    args: &'a [N],
    ret_field: Option<Arc<Field>>,
}

trait FallibleExprNode: Clone + PartialEq + Sized + 'static {
    type Schema: ?Sized + 'static;
    type Resolver<'a>: Copy;

    fn peel_alias(&self) -> &Self;
    fn data_type(&self, schema: &Self::Schema) -> Result<DataType>;
    fn return_field(&self, schema: &Self::Schema) -> Result<Arc<Field>>;
    fn extract_literal(&self) -> Option<&ScalarValue>;
    fn peel_numeric_cast<'a>(&'a self, schema: &Self::Schema) -> &'a Self;
    fn is_column(&self) -> bool;
    fn resolve_column<'a>(
        &self,
        resolver: Self::Resolver<'a>,
    ) -> Option<(&'a Self, &'a Self::Schema)>;
    fn is_infallible_leaf(&self) -> bool;
    fn is_always_fallible_node(&self) -> bool;
    fn as_not(&self) -> Option<&Self>;
    fn as_negative(&self) -> Option<&Self>;
    fn as_try_cast(&self) -> Option<&Self>;
    fn as_cast(&self, schema: &Self::Schema) -> Option<CastView<'_, Self>>;
    fn as_case(&self) -> Option<CaseView<'_, Self>>;
    fn as_binary(&self) -> Option<(&Self, Operator, &Self, bool)>;
    fn as_scalar_udf(&self, schema: &Self::Schema) -> Option<ScalarUdfView<'_, Self>>;
    fn as_higher_order_udf(&self) -> Option<&HigherOrderUDF>;
    fn any_child_fails(&self, pred: impl FnMut(&Self) -> bool) -> bool;
}

impl FallibleExprNode for Expr {
    type Schema = DFSchema;
    type Resolver<'a> = LogicalColumnResolver<'a>;

    fn peel_alias(&self) -> &Self {
        let mut cur = self;
        while let Expr::Alias(a) = cur {
            cur = a.expr.as_ref();
        }
        cur
    }

    fn data_type(&self, schema: &DFSchema) -> Result<DataType> {
        self.get_type(schema)
    }

    fn return_field(&self, schema: &DFSchema) -> Result<Arc<Field>> {
        self.to_field(schema).map(|(_, f)| f)
    }

    fn extract_literal(&self) -> Option<&ScalarValue> {
        let mut cur = self;
        loop {
            match cur {
                Expr::Literal(sv, _) => return Some(sv),
                Expr::Cast(c) => cur = c.expr.as_ref(),
                Expr::TryCast(c) => cur = c.expr.as_ref(),
                Expr::Alias(a) => cur = a.expr.as_ref(),
                _ => return None,
            }
        }
    }

    fn peel_numeric_cast<'a>(&'a self, schema: &DFSchema) -> &'a Self {
        let mut cur = self;
        while let Expr::Cast(Cast { expr: inner, field }) = cur {
            let Ok(src_dt) = inner.get_type(schema) else {
                break;
            };
            if is_lossless_numeric_guard_cast(&src_dt, field.data_type()) {
                cur = inner.as_ref();
            } else {
                break;
            }
        }
        cur
    }

    fn is_column(&self) -> bool {
        matches!(self, Expr::Column(_))
    }

    fn resolve_column<'a>(
        &self,
        resolver: Self::Resolver<'a>,
    ) -> Option<(&'a Self, &'a Self::Schema)> {
        match self {
            Expr::Column(col) => resolver(col),
            _ => None,
        }
    }

    fn is_infallible_leaf(&self) -> bool {
        matches!(
            self,
            Expr::Literal(_, _)
                | Expr::OuterReferenceColumn(_, _)
                | Expr::ScalarVariable(_, _)
                | Expr::Placeholder(_)
                | Expr::LambdaVariable(_)
        )
    }

    fn is_always_fallible_node(&self) -> bool {
        // `[SCALAR_SUBQUERY_TOO_MANY_ROWS]` can raise at runtime when >1 row is returned.
        matches!(self, Expr::ScalarSubquery(_))
    }

    fn as_not(&self) -> Option<&Self> {
        match self {
            Expr::Not(inner) => Some(inner.as_ref()),
            _ => None,
        }
    }

    fn as_negative(&self) -> Option<&Self> {
        match self {
            Expr::Negative(inner) => Some(inner.as_ref()),
            _ => None,
        }
    }

    fn as_try_cast(&self) -> Option<&Self> {
        match self {
            Expr::TryCast(tc) => Some(tc.expr.as_ref()),
            _ => None,
        }
    }

    fn as_cast(&self, _schema: &DFSchema) -> Option<CastView<'_, Self>> {
        match self {
            Expr::Cast(Cast { expr: inner, field }) => Some(CastView {
                inner: inner.as_ref(),
                target_field: Arc::clone(field),
                safe: false,
            }),
            _ => None,
        }
    }

    fn as_case(&self) -> Option<CaseView<'_, Self>> {
        match self {
            Expr::Case(Case {
                expr: base,
                when_then_expr,
                else_expr,
            }) => Some(CaseView {
                base: base.as_deref(),
                branches: CaseBranchesIter {
                    branches: CaseBranches::Boxed(when_then_expr.as_slice()),
                    idx: 0,
                },
                else_expr: else_expr.as_deref(),
            }),
            _ => None,
        }
    }

    fn as_binary(&self) -> Option<(&Self, Operator, &Self, bool)> {
        match self {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                Some((left.as_ref(), *op, right.as_ref(), false))
            }
            _ => None,
        }
    }

    fn as_scalar_udf(&self, schema: &DFSchema) -> Option<ScalarUdfView<'_, Self>> {
        match self {
            Expr::ScalarFunction(ScalarFunction { func, args }) => {
                let ret_field = self.to_field(schema).ok().map(|(_, f)| f);
                Some(ScalarUdfView {
                    func,
                    args: args.as_slice(),
                    ret_field,
                })
            }
            _ => None,
        }
    }

    fn as_higher_order_udf(&self) -> Option<&HigherOrderUDF> {
        match self {
            Expr::HigherOrderFunction(HigherOrderFunction { func, .. }) => Some(func.as_ref()),
            _ => None,
        }
    }

    fn any_child_fails(&self, mut pred: impl FnMut(&Self) -> bool) -> bool {
        let mut child_failed = false;
        let _ = self.apply_children(|child| {
            if pred(child) {
                child_failed = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        });
        child_failed
    }
}

impl FallibleExprNode for Arc<dyn PhysicalExpr> {
    type Schema = Schema;
    type Resolver<'a> = PhysicalColumnResolver<'a>;

    fn peel_alias(&self) -> &Self {
        self
    }

    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        PhysicalExpr::data_type(self.as_ref(), schema)
    }

    fn return_field(&self, schema: &Schema) -> Result<Arc<Field>> {
        PhysicalExpr::return_field(self.as_ref(), schema)
    }

    fn extract_literal(&self) -> Option<&ScalarValue> {
        let mut cur = self;
        loop {
            if let Some(lit) = cur.downcast_ref::<PhysicalLiteral>() {
                return Some(lit.value());
            }
            if let Some(c) = cur.downcast_ref::<PhysicalCastExpr>() {
                cur = c.expr();
                continue;
            }
            if let Some(c) = cur.downcast_ref::<PhysicalTryCastExpr>() {
                cur = c.expr();
                continue;
            }
            return None;
        }
    }

    fn peel_numeric_cast<'a>(&'a self, schema: &Schema) -> &'a Self {
        let mut cur = self;
        while let Some(cast) = cur.downcast_ref::<PhysicalCastExpr>() {
            let Ok(src_dt) = cast.expr().data_type(schema) else {
                break;
            };
            if is_lossless_numeric_guard_cast(&src_dt, cast.cast_type()) {
                cur = cast.expr();
            } else {
                break;
            }
        }
        cur
    }

    fn is_column(&self) -> bool {
        self.is::<PhysicalColumn>()
    }

    fn resolve_column<'a>(
        &self,
        resolver: Self::Resolver<'a>,
    ) -> Option<(&'a Self, &'a Self::Schema)> {
        self.downcast_ref::<PhysicalColumn>()
            .and_then(|c| resolver(c.index()))
    }

    fn is_infallible_leaf(&self) -> bool {
        self.is::<PhysicalLiteral>()
    }

    fn is_always_fallible_node(&self) -> bool {
        self.is::<ScalarSubqueryExpr>()
    }

    fn as_not(&self) -> Option<&Self> {
        self.downcast_ref::<PhysicalNotExpr>()
            .map(PhysicalNotExpr::arg)
    }

    fn as_negative(&self) -> Option<&Self> {
        self.downcast_ref::<PhysicalNegativeExpr>()
            .map(PhysicalNegativeExpr::arg)
    }

    fn as_try_cast(&self) -> Option<&Self> {
        self.downcast_ref::<PhysicalTryCastExpr>()
            .map(PhysicalTryCastExpr::expr)
    }

    fn as_cast(&self, schema: &Schema) -> Option<CastView<'_, Self>> {
        let cast = self.downcast_ref::<PhysicalCastExpr>()?;
        let target_field = cast
            .return_field(schema)
            .unwrap_or_else(|_| Arc::new(Field::new("cast", cast.cast_type().clone(), true)));
        Some(CastView {
            inner: cast.expr(),
            target_field,
            safe: cast.cast_options().safe,
        })
    }

    fn as_case(&self) -> Option<CaseView<'_, Self>> {
        let case_e = self.downcast_ref::<PhysicalCaseExpr>()?;
        Some(CaseView {
            base: case_e.expr(),
            branches: CaseBranchesIter {
                branches: CaseBranches::Direct(case_e.when_then_expr()),
                idx: 0,
            },
            else_expr: case_e.else_expr(),
        })
    }

    fn as_binary(&self) -> Option<(&Self, Operator, &Self, bool)> {
        let bin = self.downcast_ref::<PhysicalBinaryExpr>()?;
        let op = *bin.op();
        let fail_on_overflow = matches!(op, Operator::Plus | Operator::Minus | Operator::Multiply)
            && bin != &PhysicalBinaryExpr::new(Arc::clone(bin.left()), op, Arc::clone(bin.right()));
        Some((bin.left(), op, bin.right(), fail_on_overflow))
    }

    fn as_scalar_udf(&self, schema: &Schema) -> Option<ScalarUdfView<'_, Self>> {
        let sf = self.downcast_ref::<ScalarFunctionExpr>()?;
        let ret_field = PhysicalExpr::return_field(self.as_ref(), schema).ok();
        Some(ScalarUdfView {
            func: sf.fun(),
            args: sf.args(),
            ret_field,
        })
    }

    fn as_higher_order_udf(&self) -> Option<&HigherOrderUDF> {
        self.downcast_ref::<HigherOrderFunctionExpr>()
            .map(HigherOrderFunctionExpr::fun)
    }

    fn any_child_fails(&self, pred: impl FnMut(&Self) -> bool) -> bool {
        self.children().into_iter().any(pred)
    }
}

fn extract_positive_guards<N: FallibleExprNode>(
    cond: &N,
    schema: &N::Schema,
    out: &mut Vec<GuardKind<N>>,
) {
    let cond = cond.peel_alias();
    if let Some(inner) = cond.as_not() {
        extract_negated_guards(inner, schema, out);
        return;
    }
    let Some((left, op, right, _)) = cond.as_binary() else {
        return;
    };
    match op {
        Operator::And => {
            extract_positive_guards(left, schema, out);
            extract_positive_guards(right, schema, out);
        }
        Operator::NotEq => {
            if right.extract_literal().is_some_and(is_zero_scalar) {
                out.push(GuardKind::NonZero(left.peel_numeric_cast(schema).clone()));
            } else if left.extract_literal().is_some_and(is_zero_scalar) {
                out.push(GuardKind::NonZero(right.peel_numeric_cast(schema).clone()));
            }
        }
        Operator::Gt => {
            if right
                .extract_literal()
                .is_some_and(is_non_negative_finite_scalar)
            {
                out.push(GuardKind::Positive(left.peel_numeric_cast(schema).clone()));
            } else if left
                .extract_literal()
                .is_some_and(is_non_positive_finite_scalar)
            {
                out.push(GuardKind::Negative(right.peel_numeric_cast(schema).clone()));
            }
        }
        Operator::GtEq => {
            if right
                .extract_literal()
                .is_some_and(is_positive_finite_scalar)
            {
                out.push(GuardKind::Positive(left.peel_numeric_cast(schema).clone()));
            } else if left
                .extract_literal()
                .is_some_and(is_negative_finite_scalar)
            {
                out.push(GuardKind::Negative(right.peel_numeric_cast(schema).clone()));
            }
        }
        Operator::Lt => {
            if right
                .extract_literal()
                .is_some_and(is_non_positive_finite_scalar)
            {
                out.push(GuardKind::Negative(left.peel_numeric_cast(schema).clone()));
            } else if left
                .extract_literal()
                .is_some_and(is_non_negative_finite_scalar)
            {
                out.push(GuardKind::Positive(right.peel_numeric_cast(schema).clone()));
            }
        }
        Operator::LtEq => {
            if right
                .extract_literal()
                .is_some_and(is_negative_finite_scalar)
            {
                out.push(GuardKind::Negative(left.peel_numeric_cast(schema).clone()));
            } else if left
                .extract_literal()
                .is_some_and(is_positive_finite_scalar)
            {
                out.push(GuardKind::Positive(right.peel_numeric_cast(schema).clone()));
            }
        }
        _ => {}
    }
}

fn extract_negated_guards<N: FallibleExprNode>(
    cond: &N,
    schema: &N::Schema,
    out: &mut Vec<GuardKind<N>>,
) {
    let cond = cond.peel_alias();
    if let Some(inner) = cond.as_not() {
        extract_positive_guards(inner, schema, out);
        return;
    }
    let Some((left, op, right, _)) = cond.as_binary() else {
        return;
    };
    if op == Operator::Eq {
        if right.extract_literal().is_some_and(is_zero_scalar) {
            out.push(GuardKind::NonZero(left.peel_numeric_cast(schema).clone()));
        } else if left.extract_literal().is_some_and(is_zero_scalar) {
            out.push(GuardKind::NonZero(right.peel_numeric_cast(schema).clone()));
        }
    } else if op == Operator::Or {
        extract_negated_guards(left, schema, out);
        extract_negated_guards(right, schema, out);
    }
}

fn guards_prove_nonzero<N: FallibleExprNode>(
    target: &N,
    schema: &N::Schema,
    guards: &[GuardKind<N>],
) -> bool {
    let peeled = target.peel_numeric_cast(schema);
    guards.iter().any(|g| match g {
        GuardKind::NonZero(e) | GuardKind::Positive(e) | GuardKind::Negative(e) => {
            e == peeled || e == target
        }
    })
}

fn when_contradicted_by_guards<N: FallibleExprNode>(
    when_expr: &N,
    schema: &N::Schema,
    guards: &[GuardKind<N>],
) -> bool {
    let Some((left, Operator::Eq, right, _)) = when_expr.peel_alias().as_binary() else {
        return false;
    };
    if right.extract_literal().is_some_and(is_zero_scalar) {
        guards_prove_nonzero(left, schema, guards)
    } else if left.extract_literal().is_some_and(is_zero_scalar) {
        guards_prove_nonzero(right, schema, guards)
    } else {
        false
    }
}

fn guards_prove_safe_divisor<N: FallibleExprNode>(
    divisor: &N,
    divisor_dt: &DataType,
    schema: &N::Schema,
    guards: &[GuardKind<N>],
) -> bool {
    let mut peeled_divisor = divisor.peel_alias();
    if let Some(mut case_view) = peeled_divisor.as_case()
        && case_view.base.is_none()
        && let Some(else_e) = case_view.else_expr
        && let Some((w, _)) = case_view.branches.next()
        && case_view.branches.next().is_none()
        && when_contradicted_by_guards(w, schema, guards)
    {
        peeled_divisor = else_e;
    }
    let peeled = peeled_divisor.peel_numeric_cast(schema);
    let is_signed_int = matches!(
        unwrap_dictionary_and_ree(divisor_dt),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    );
    guards.iter().any(|g| match g {
        GuardKind::Positive(e) => e == peeled || e == peeled_divisor,
        GuardKind::Negative(e) | GuardKind::NonZero(e) => {
            !is_signed_int && (e == peeled || e == peeled_divisor)
        }
    })
}

fn expr_max_decimal_digits<N: FallibleExprNode>(
    expr: &N,
    schema: &N::Schema,
    depth: u8,
) -> Option<(i32, i32)> {
    if depth > 8 {
        return None;
    }
    let expr = expr.peel_alias();
    if let Some(cast) = expr.as_cast(schema) {
        let (ii, ifrac) = expr_max_decimal_digits(cast.inner, schema, depth + 1)?;
        let (di, dfrac) = primitive_max_digits(cast.target_field.data_type())?;
        return (di >= ii && dfrac >= ifrac).then_some((ii, dfrac));
    }
    if let Some((left, op, right, _)) = expr.as_binary() {
        let (li, lf) = expr_max_decimal_digits(left, schema, depth + 1)?;
        let (ri, rf) = expr_max_decimal_digits(right, schema, depth + 1)?;
        return match op {
            Operator::Plus | Operator::Minus => Some((li.max(ri) + 1, lf.max(rf))),
            _ => None,
        };
    }
    let dt = expr.data_type(schema).ok()?;
    primitive_max_digits(&dt)
}

fn is_nullif_zero<N: FallibleExprNode>(expr: &N, schema: &N::Schema) -> bool {
    let Some(ScalarUdfView { func, args, .. }) = expr.peel_alias().as_scalar_udf(schema) else {
        return false;
    };
    let udf = peel_udf_wrappers(func);
    udf.inner().is::<NullIfFunc>()
        && args
            .get(1)
            .and_then(FallibleExprNode::extract_literal)
            .is_some_and(is_zero_scalar)
}

fn can_fail_rec<'r, N: FallibleExprNode + 'r>(
    expr: &N,
    schema: &N::Schema,
    ansi_mode: bool,
    overrides: FallibilityOverrides,
    col_resolver: Option<N::Resolver<'r>>,
    guards: &mut Vec<GuardKind<N>>,
    in_comparison_operand: bool,
    col_depth: u8,
) -> bool {
    let expr = expr.peel_alias();
    if expr.is_column() {
        if col_depth < 4
            && let Some(resolve) = col_resolver
            && let Some((resolved_expr, child_schema)) = expr.resolve_column(resolve)
        {
            let mut child_guards = Vec::new();
            return can_fail_rec::<N>(
                resolved_expr,
                child_schema,
                ansi_mode,
                overrides,
                None,
                &mut child_guards,
                in_comparison_operand,
                col_depth + 1,
            );
        }
        return false;
    }
    if expr.is_infallible_leaf() {
        return false;
    }
    if expr.is_always_fallible_node() {
        return true;
    }
    if let Some(inner) = expr.as_try_cast() {
        return can_fail_rec(
            inner,
            schema,
            ansi_mode,
            overrides,
            col_resolver,
            guards,
            false,
            col_depth,
        );
    }
    if let Some(cast) = expr.as_cast(schema) {
        if can_fail_rec(
            cast.inner,
            schema,
            ansi_mode,
            overrides,
            col_resolver,
            guards,
            false,
            col_depth,
        ) {
            return true;
        }
        if cast.safe {
            return false;
        }
        let Ok(src_field) = cast.inner.return_field(schema) else {
            return true;
        };
        let dst_field = cast.target_field;
        if in_comparison_operand
            && is_implicit_float_decimal_comparison_cast(
                src_field.data_type(),
                dst_field.data_type(),
            )
        {
            return false;
        }
        if let Some((dst_p, dst_s)) = decimal_precision_scale(dst_field.data_type())
            && dst_s >= 0
            && let Some((max_int, _)) = expr_max_decimal_digits(cast.inner, schema, 0)
            && i32::from(dst_p) - i32::from(dst_s) >= max_int
        {
            return false;
        }
        return CastSemantics::classify(src_field.as_ref(), dst_field.as_ref(), None)
            .can_fail(true, false);
    }
    if let Some(inner) = expr.as_negative() {
        if can_fail_rec(
            inner,
            schema,
            ansi_mode,
            overrides,
            col_resolver,
            guards,
            false,
            col_depth,
        ) {
            return true;
        }
        let Ok(dt) = inner.data_type(schema) else {
            return ansi_mode;
        };
        return matches!(
            unwrap_dictionary_and_ree(&dt),
            DataType::Duration(_) | DataType::Interval(_)
        ) || (ansi_mode
            && matches!(
                unwrap_dictionary_and_ree(&dt),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ));
    }
    if let Some(case_view) = expr.as_case() {
        if let Some(b) = case_view.base
            && can_fail_rec(
                b,
                schema,
                ansi_mode,
                overrides,
                col_resolver,
                guards,
                false,
                col_depth,
            )
        {
            return true;
        }
        let saved_len = guards.len();
        let mut failed = false;
        for (w, t) in case_view.branches {
            if can_fail_rec(
                w,
                schema,
                ansi_mode,
                overrides,
                col_resolver,
                guards,
                false,
                col_depth,
            ) {
                failed = true;
                break;
            }
            if case_view.base.is_none() && when_contradicted_by_guards(w, schema, guards) {
                continue;
            }
            let branch_saved = guards.len();
            if case_view.base.is_none() {
                extract_positive_guards(w, schema, guards);
            }
            let then_failed = can_fail_rec(
                t,
                schema,
                ansi_mode,
                overrides,
                col_resolver,
                guards,
                false,
                col_depth,
            );
            guards.truncate(branch_saved);
            if then_failed {
                failed = true;
                break;
            }
            if case_view.base.is_none() {
                extract_negated_guards(w, schema, guards);
            } else if let Some(b) = case_view.base
                && w.extract_literal().is_some_and(is_zero_scalar)
            {
                guards.push(GuardKind::NonZero(b.peel_numeric_cast(schema).clone()));
            }
        }
        if !failed && let Some(e) = case_view.else_expr {
            failed = can_fail_rec(
                e,
                schema,
                ansi_mode,
                overrides,
                col_resolver,
                guards,
                false,
                col_depth,
            );
        }
        guards.truncate(saved_len);
        return failed;
    }
    if let Some((left, op, right, fail_on_overflow)) = expr.as_binary() {
        let cmp_operand = is_comparison_op(op);
        if can_fail_rec(
            left,
            schema,
            ansi_mode,
            overrides,
            col_resolver,
            guards,
            cmp_operand,
            col_depth,
        ) {
            return true;
        }
        let saved_len = guards.len();
        if op == Operator::And {
            extract_positive_guards(left, schema, guards);
        } else if op == Operator::Or {
            extract_negated_guards(left, schema, guards);
        }
        let right_failed = can_fail_rec(
            right,
            schema,
            ansi_mode,
            overrides,
            col_resolver,
            guards,
            cmp_operand,
            col_depth,
        );
        let op_failed = if right_failed {
            true
        } else {
            match op {
                Operator::Divide | Operator::Modulo => {
                    let rhs_dt = right.data_type(schema).unwrap_or(DataType::Int64);
                    let raw_dt = unwrap_dictionary_and_ree(&rhs_dt);
                    !(matches!(
                        raw_dt,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    ) || right.extract_literal().is_some_and(is_safe_divisor_scalar)
                        || (!raw_dt.is_signed_integer() && is_nullif_zero(right, schema))
                        || guards_prove_safe_divisor(right, raw_dt, schema, guards))
                }
                Operator::Plus | Operator::Minus | Operator::Multiply => {
                    if fail_on_overflow {
                        true
                    } else {
                        // Arrow 60.2 performs checked overflow arithmetic on `Decimal*`,
                        // `Duration`/`Interval`, and `Timestamp - Timestamp` even in wrapping mode.
                        let is_checked_dt = |dt: &DataType| {
                            let raw = unwrap_dictionary_and_ree(dt);
                            matches!(
                                raw,
                                DataType::Duration(_)
                                    | DataType::Interval(_)
                                    | DataType::Decimal32(_, _)
                                    | DataType::Decimal64(_, _)
                                    | DataType::Decimal128(_, _)
                                    | DataType::Decimal256(_, _)
                            ) || (op == Operator::Minus && matches!(raw, DataType::Timestamp(_, _)))
                        };
                        left.data_type(schema)
                            .ok()
                            .is_none_or(|dt| is_checked_dt(&dt))
                            || right
                                .data_type(schema)
                                .ok()
                                .is_none_or(|dt| is_checked_dt(&dt))
                    }
                }
                _ => false,
            }
        };
        guards.truncate(saved_len);
        return op_failed;
    }
    if let Some(ScalarUdfView {
        func,
        args,
        ret_field,
    }) = expr.as_scalar_udf(schema)
    {
        if func.inner().is::<SailBarrier>() || func.inner().is::<PreserveTypeMetadataUdf>() {
            return args.first().is_some_and(|inner| {
                can_fail_rec(
                    inner,
                    schema,
                    ansi_mode,
                    overrides,
                    col_resolver,
                    guards,
                    in_comparison_operand,
                    col_depth,
                )
            });
        }
        for arg in args {
            if can_fail_rec(
                arg,
                schema,
                ansi_mode,
                overrides,
                col_resolver,
                guards,
                false,
                col_depth,
            ) {
                return true;
            }
        }
        let peeled = peel_udf_wrappers(func);
        let mut arg_types = Vec::with_capacity(args.len());
        let mut arg_nullable = Vec::with_capacity(args.len());
        let mut scalar_args = Vec::with_capacity(args.len());
        for arg in args {
            match arg.return_field(schema) {
                Ok(f) => {
                    arg_types.push(f.data_type().clone());
                    arg_nullable.push(f.is_nullable());
                }
                Err(_) => {
                    arg_types.push(DataType::Null);
                    arg_nullable.push(true);
                }
            }
            scalar_args.push(arg.extract_literal());
        }
        let call_args = ScalarUdfFallibilityArgs {
            arg_types: &arg_types,
            arg_nullable: &arg_nullable,
            scalar_args: &scalar_args,
            return_field: ret_field.as_deref(),
            ansi_mode,
        };
        if let Some(resolver) = overrides.scalar_udf
            && let Some(can_fail) = resolver(peeled, &call_args)
        {
            return can_fail;
        }
        return builtin_udf_can_fail(peeled, &call_args);
    }
    if let Some(hof) = expr.as_higher_order_udf() {
        let hof_fails = match overrides.higher_order_udf {
            Some(resolver) => resolver(hof, ansi_mode).unwrap_or(true),
            None => true,
        };
        if hof_fails {
            return true;
        }
    }
    expr.any_child_fails(|child| {
        can_fail_rec(
            child,
            schema,
            ansi_mode,
            overrides,
            col_resolver,
            guards,
            false,
            col_depth,
        )
    })
}

fn substitute_columns<'a, N>(expr: &N, resolve: N::Resolver<'a>) -> Option<(N, &'a N::Schema)>
where
    N: FallibleExprNode + TreeNode + 'a,
{
    let mut target_schema: Option<&'a N::Schema> = None;
    let mut any_resolved = false;
    let mut mismatch = false;
    let transformed = expr
        .clone()
        .transform_up(|node| {
            if node.is_column() {
                if let Some((resolved, child_schema)) = node.resolve_column(resolve) {
                    if let Some(prev) = target_schema {
                        if !std::ptr::eq(prev, child_schema) {
                            mismatch = true;
                            return Ok(Transformed::no(node));
                        }
                    } else {
                        target_schema = Some(child_schema);
                    }
                    any_resolved = true;
                    Ok(Transformed::yes(resolved.clone()))
                } else {
                    mismatch = true;
                    Ok(Transformed::no(node))
                }
            } else {
                Ok(Transformed::no(node))
            }
        })
        .ok()?;
    if !any_resolved || mismatch {
        return None;
    }
    Some((transformed.data, target_schema?))
}

/// Evaluates whether logical `expr` can fail at runtime under `ansi_mode`, optionally resolving
/// column references through child projections (`col_resolver`).
pub fn logical_expr_can_fail_with(
    expr: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    overrides: FallibilityOverrides,
    col_resolver: Option<LogicalColumnResolver<'_>>,
) -> bool {
    if let Some(resolve) = col_resolver
        && let Some((substituted, child_schema)) = substitute_columns(expr, resolve)
    {
        let mut guards = Vec::new();
        return can_fail_rec(
            &substituted,
            child_schema,
            ansi_mode,
            overrides,
            None,
            &mut guards,
            false,
            0,
        );
    }
    let mut guards = Vec::new();
    can_fail_rec(
        expr,
        schema,
        ansi_mode,
        overrides,
        col_resolver,
        &mut guards,
        false,
        0,
    )
}

/// Evaluates whether physical `expr` can fail at runtime under `ansi_mode`, optionally resolving
/// column indices through a 1-level child `ProjectionExec`.
pub fn physical_expr_can_fail_with(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    overrides: FallibilityOverrides,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
) -> bool {
    if let Some(resolve) = col_resolver
        && let Some((substituted, child_schema)) = substitute_columns(expr, resolve)
    {
        let mut guards = Vec::new();
        return can_fail_rec(
            &substituted,
            child_schema,
            ansi_mode,
            overrides,
            None,
            &mut guards,
            false,
            0,
        );
    }
    let mut guards = Vec::new();
    can_fail_rec(
        expr,
        schema,
        ansi_mode,
        overrides,
        col_resolver,
        &mut guards,
        false,
        0,
    )
}

/// Returns `true` if physical `expr` contains any volatile scalar function call.
pub fn physical_expr_is_volatile(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|node| {
        if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
            return Ok(sf.fun().signature().volatility == Volatility::Volatile);
        }
        if let Some(hof) = node.downcast_ref::<HigherOrderFunctionExpr>() {
            return Ok(hof.fun().signature().volatility == Volatility::Volatile);
        }
        Ok(false)
    })
    .unwrap_or(false)
}

/// Conservative total-function allowlist for upstream DataFusion / `datafusion-spark` UDFs
/// (matching Spark `Expression.scala:190`, where `isTotal` defaults to `false`).
fn builtin_udf_can_fail(udf: &ScalarUDF, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
    let inner = udf.inner();
    if inner.is::<InputFileBlockStartFunc>()
        || inner.is::<InputFileBlockLengthFunc>()
        || inner.is::<NullIfFunc>()
    {
        return false;
    }
    if inner.is::<UuidCast>() || inner.is::<FactorialFunc>() || inner.is::<ChrFunc>() {
        return true;
    }

    match udf.name() {
        // Conditional / null handling
        "coalesce" | "nvl" | "nvl2" | "ifnull" | "nullif" | "nanvl" | "isnan" | "iszero"
        | "greatest" | "least" => false,
        // Struct / field extraction
        "struct" | "named_struct" | "get_field" => false,
        // Total array / map constructors & inspectors (note: Sail's ANSI `element_at` uses `RaiseError`)
        "make_array" | "array" | "array_append" | "array_push_back" | "list_append"
        | "list_push_back" | "array_prepend" | "array_push_front" | "list_prepend"
        | "list_push_front" | "array_concat" | "array_cat" | "list_concat" | "list_cat"
        | "array_has" | "array_has_all" | "array_has_any" | "list_has" | "list_has_all"
        | "list_has_any" | "array_position" | "list_position" | "array_positions"
        | "list_positions" | "array_dims" | "list_dims" | "array_ndims" | "list_ndims"
        | "array_length" | "list_length" | "cardinality" | "array_empty" | "empty"
        | "list_empty" | "flatten" | "array_distinct" | "list_distinct" | "array_except"
        | "list_except" | "array_intersect" | "list_intersect" | "array_union" | "list_union"
        | "array_remove" | "list_remove" | "array_remove_n" | "list_remove_n"
        | "array_remove_all" | "list_remove_all" | "array_replace" | "list_replace"
        | "array_replace_n" | "list_replace_n" | "array_replace_all" | "list_replace_all"
        | "array_reverse" | "list_reverse" | "array_sort" | "list_sort" | "array_slice"
        | "list_slice" | "array_element" | "array_extract" | "list_element" | "list_extract"
        | "array_to_string" | "array_join" | "list_to_string" | "map_keys" | "map_values"
        | "map_entries" | "map_extract" => false,
        // Total string, URL-encode, & hash functions
        "lower" | "upper" | "trim" | "btrim" | "ltrim" | "rtrim" | "character_length"
        | "char_length" | "length" | "spark_length" | "octet_length" | "bit_length" | "ascii"
        | "concat" | "concat_ws" | "reverse" | "initcap" | "starts_with" | "ends_with"
        | "contains" | "strpos" | "instr" | "locate" | "substr" | "substring" | "left"
        | "right" | "lpad" | "rpad" | "repeat" | "replace" | "translate" | "split_part"
        | "levenshtein" | "soundex" | "overlay" | "space" | "find_in_set" | "input_file_name"
        | "md5" | "sha1" | "sha" | "sha2" | "sha224" | "sha256" | "sha384" | "sha512"
        | "xxhash64" | "spark_xxhash64" | "crc32" | "hex" | "spark_hex" | "unhex"
        | "spark_unhex" | "url_encode" | "try_url_decode" | "uuid" => false,
        // Total floating-point / trig math & total bitwise functions
        "acos" | "acosh" | "asin" | "asinh" | "atan" | "atanh" | "atan2" | "cbrt" | "ceil"
        | "cot" | "cos" | "cosh" | "degrees" | "exp" | "expm1" | "floor" | "ln" | "log"
        | "log2" | "log10" | "pi" | "power" | "pow" | "radians" | "random" | "signum" | "sin"
        | "sinh" | "sqrt" | "tan" | "tanh" | "trunc" | "e" | "bit_count" | "bit_get"
        | "shiftrightunsigned" => false,
        "abs" => !args
            .arg_types
            .first()
            .map(unwrap_dictionary_and_ree)
            .is_some_and(|dt| dt.is_floating() || dt.is_unsigned_integer()),
        _ => true,
    }
}
