// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, i256};
use datafusion::functions::core::nullif::NullIfFunc;
use datafusion::functions_window::rank::{dense_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CaseExpr as PhysicalCaseExpr, CastExpr as PhysicalCastExpr,
    Column as PhysicalColumn, Literal as PhysicalLiteral, NegativeExpr as PhysicalNegativeExpr,
    NotExpr as PhysicalNotExpr, TryCastExpr as PhysicalTryCastExpr,
};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::window::{StandardWindowExpr, WindowExpr};
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::partitioned_topk::PartitionedTopKExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec, WindowUDFExpr};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{BinaryExpr, Case, Cast, HigherOrderFunction, ScalarFunction};
use datafusion_expr::logical_plan::LogicalPlan;
use datafusion_expr::{
    Expr, ExprSchemable, HigherOrderUDF, HigherOrderUDFImpl, Operator, ScalarUDF, ScalarUDFImpl,
    Volatility, WindowFunctionDefinition, WindowUDF,
};

use crate::data_type::{
    CastSemantics, is_positive_finite_scalar, is_safe_divisor_scalar, is_zero_scalar,
    unwrap_dictionary_and_ree,
};
use crate::input_file::{InputFileBlockLengthFunc, InputFileBlockStartFunc};
use crate::udf::{MetadataPreservingScalarUdf, PreserveTypeMetadataUdf, SailBarrier};

/// Call-site argument metadata passed to [`SailScalarUdfFallibility::can_fail`].
pub struct ScalarUdfFallibilityArgs<'a> {
    pub arg_types: &'a [DataType],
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

pub type RankingWindowUdfCheck = fn(&WindowUDF) -> bool;

#[derive(Clone, Copy, Default)]
pub struct FallibilityOverrides {
    pub scalar_udf: Option<UdfFallibilityOverride>,
    pub higher_order_udf: Option<HigherOrderUdfFallibilityOverride>,
    pub is_ranking_window_udf: Option<RankingWindowUdfCheck>,
}

fn peel_udf_wrappers(mut udf: &ScalarUDF) -> &ScalarUDF {
    while let Some(wrapper) = udf.inner().downcast_ref::<MetadataPreservingScalarUdf>() {
        udf = wrapper.inner_udf().as_ref();
    }
    udf
}

fn is_ranking_udwf(udwf: &WindowUDF, overrides: FallibilityOverrides) -> bool {
    udwf == rank_udwf().as_ref()
        || udwf == dense_rank_udwf().as_ref()
        || udwf == row_number_udwf().as_ref()
        || overrides.is_ranking_window_udf.is_some_and(|f| f(udwf))
}

fn is_physical_ranking_window_expr(
    we: &Arc<dyn WindowExpr>,
    overrides: FallibilityOverrides,
) -> bool {
    we.as_any()
        .downcast_ref::<StandardWindowExpr>()
        .and_then(|swe| {
            swe.get_standard_func_expr()
                .as_any()
                .downcast_ref::<WindowUDFExpr>()
        })
        .is_some_and(|udf| is_ranking_udwf(udf.fun(), overrides))
}

fn is_physical_schema_passthrough(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<RepartitionExec>()
        || plan.is::<SortExec>()
        || plan.is::<SortPreservingMergeExec>()
        || plan.is::<CoalescePartitionsExec>()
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

fn decimal_max_precision_and_shape(dt: &DataType) -> Option<(u8, u8, i8)> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Decimal32(p, s) => Some((9, *p, *s)),
        DataType::Decimal64(p, s) => Some((18, *p, *s)),
        DataType::Decimal128(p, s) => Some((38, *p, *s)),
        DataType::Decimal256(p, s) => Some((76, *p, *s)),
        _ => None,
    }
}

fn i256_decimal_digits(v: i256) -> i32 {
    if v == i256::ZERO {
        return 0;
    }
    let ten = i256::from_i128(10);
    let mut rem = if v == i256::MIN {
        // |i256::MIN| has 78 digits (5.78e76)
        return 78;
    } else if v < i256::ZERO {
        v.wrapping_neg()
    } else {
        v
    };
    let mut digits = 0;
    while rem != i256::ZERO && digits < 78 {
        rem = rem.wrapping_div(ten);
        digits += 1;
    }
    digits
}

fn scalar_decimal_digit_bounds(sv: &ScalarValue) -> Option<(bool, i32, i32)> {
    match sv {
        ScalarValue::Decimal32(Some(v), _, s) if *s >= 0 => {
            if *v == 0 {
                return Some((true, 0, 0));
            }
            let d = i128::from(*v).unsigned_abs().ilog10() as i32 + 1;
            Some((false, (d - i32::from(*s)).max(0), d))
        }
        ScalarValue::Decimal64(Some(v), _, s) if *s >= 0 => {
            if *v == 0 {
                return Some((true, 0, 0));
            }
            let d = i128::from(*v).unsigned_abs().ilog10() as i32 + 1;
            Some((false, (d - i32::from(*s)).max(0), d))
        }
        ScalarValue::Decimal128(Some(v), _, s) if *s >= 0 => {
            if *v == 0 {
                return Some((true, 0, 0));
            }
            let d = v.unsigned_abs().ilog10() as i32 + 1;
            Some((false, (d - i32::from(*s)).max(0), d))
        }
        ScalarValue::Decimal256(Some(v), _, s) if *s >= 0 => {
            if *v == i256::ZERO {
                return Some((true, 0, 0));
            }
            let d = i256_decimal_digits(*v);
            Some((false, (d - i32::from(*s)).max(0), d))
        }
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
    type Plan: ?Sized + 'static;

    fn peel_alias(&self) -> &Self;
    fn data_type(&self, schema: &Self::Schema) -> Result<DataType>;
    fn return_field(&self, schema: &Self::Schema) -> Result<Arc<Field>>;
    fn extract_literal(&self) -> Option<&ScalarValue>;
    fn peel_numeric_cast<'a>(&'a self, schema: &Self::Schema) -> &'a Self;
    fn is_column(&self) -> bool;
    fn resolve_projected_column<'a>(
        &self,
        outer_schema: &Self::Schema,
        plan: &'a Self::Plan,
    ) -> Option<(&'a Self, &'a Self::Schema, &'a Self::Plan)>;
    fn is_ranking_window_output(
        &self,
        schema: &Self::Schema,
        plan: Option<&Self::Plan>,
        overrides: FallibilityOverrides,
    ) -> bool;
    fn is_infallible_leaf(&self) -> bool;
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
    type Plan = LogicalPlan;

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

    fn resolve_projected_column<'a>(
        &self,
        outer_schema: &DFSchema,
        mut plan: &'a LogicalPlan,
    ) -> Option<(&'a Self, &'a DFSchema, &'a LogicalPlan)> {
        let Expr::Column(col) = self else {
            return None;
        };
        loop {
            match plan {
                LogicalPlan::SubqueryAlias(sa) => plan = sa.input.as_ref(),
                LogicalPlan::Projection(proj) => {
                    let idx = outer_schema
                        .index_of_column(col)
                        .ok()
                        .or_else(|| proj.schema.index_of_column_by_name(None, &col.name))?;
                    let resolved = proj.expr.get(idx)?.peel_alias();
                    return Some((resolved, proj.input.schema().as_ref(), proj.input.as_ref()));
                }
                _ => return None,
            }
        }
    }

    fn is_ranking_window_output(
        &self,
        schema: &DFSchema,
        plan: Option<&LogicalPlan>,
        overrides: FallibilityOverrides,
    ) -> bool {
        let cur = self.peel_alias();
        if let Expr::WindowFunction(wf) = cur {
            return matches!(
                &wf.fun,
                WindowFunctionDefinition::WindowUDF(udwf) if is_ranking_udwf(udwf, overrides)
            );
        }
        let (Expr::Column(col), Some(mut cur_plan)) = (cur, plan) else {
            return false;
        };
        let Ok(mut idx) = schema.index_of_column(col) else {
            return false;
        };
        for _ in 0..16 {
            match cur_plan {
                LogicalPlan::SubqueryAlias(sa) => cur_plan = sa.input.as_ref(),
                LogicalPlan::Sort(s) => cur_plan = s.input.as_ref(),
                LogicalPlan::Repartition(r) => cur_plan = r.input.as_ref(),
                LogicalPlan::Filter(f) => cur_plan = f.input.as_ref(),
                LogicalPlan::Projection(p) => {
                    let Some(e) = p.expr.get(idx).map(Self::peel_alias) else {
                        return false;
                    };
                    match e {
                        Expr::WindowFunction(wf) => {
                            return matches!(
                                &wf.fun,
                                WindowFunctionDefinition::WindowUDF(udwf)
                                    if is_ranking_udwf(udwf, overrides)
                            );
                        }
                        Expr::Column(c) => {
                            let Ok(next_idx) = p.input.schema().index_of_column(c) else {
                                return false;
                            };
                            idx = next_idx;
                            cur_plan = p.input.as_ref();
                        }
                        _ => return false,
                    }
                }
                LogicalPlan::Window(w) => {
                    let input_len = w.input.schema().fields().len();
                    if idx < input_len {
                        cur_plan = w.input.as_ref();
                    } else {
                        let Some(we) = w.window_expr.get(idx - input_len).map(Self::peel_alias)
                        else {
                            return false;
                        };
                        return matches!(
                            we,
                            Expr::WindowFunction(wf)
                                if matches!(
                                    &wf.fun,
                                    WindowFunctionDefinition::WindowUDF(udwf)
                                        if is_ranking_udwf(udwf, overrides)
                                )
                        );
                    }
                }
                _ => return false,
            }
        }
        false
    }

    fn is_infallible_leaf(&self) -> bool {
        // Correlated scalar subqueries that can return >1 row per outer key are wrapped in
        // `ScalarSubqueryResult` (`can_fail = true`) during resolution; `Expr::ScalarSubquery`
        // itself is either uncorrelated (evaluated once up front by `ScalarSubqueryExec`) or
        // single-row aggregate/limit.
        matches!(
            self,
            Expr::Literal(_, _)
                | Expr::OuterReferenceColumn(_, _)
                | Expr::ScalarVariable(_, _)
                | Expr::Placeholder(_)
                | Expr::LambdaVariable(_)
                | Expr::ScalarSubquery(_)
        )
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
    type Plan = dyn ExecutionPlan;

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

    fn resolve_projected_column<'a>(
        &self,
        _outer_schema: &Schema,
        mut plan: &'a dyn ExecutionPlan,
    ) -> Option<(&'a Self, &'a Schema, &'a dyn ExecutionPlan)> {
        let col = self.downcast_ref::<PhysicalColumn>()?;
        for _ in 0..8 {
            if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
                let pe = proj.expr().get(col.index())?;
                return Some((
                    &pe.expr,
                    proj.input().properties().eq_properties.schema().as_ref(),
                    proj.input().as_ref(),
                ));
            }
            if is_physical_schema_passthrough(plan) {
                plan = plan.children().first().copied()?.as_ref();
            } else {
                return None;
            }
        }
        None
    }

    fn is_ranking_window_output(
        &self,
        _schema: &Schema,
        plan: Option<&dyn ExecutionPlan>,
        overrides: FallibilityOverrides,
    ) -> bool {
        let (Some(col), Some(mut cur_plan)) = (self.downcast_ref::<PhysicalColumn>(), plan) else {
            return false;
        };
        let mut idx = col.index();
        for _ in 0..16 {
            if let Some(proj) = cur_plan.downcast_ref::<ProjectionExec>() {
                let Some(pe) = proj.expr().get(idx) else {
                    return false;
                };
                let Some(c) = pe.expr.downcast_ref::<PhysicalColumn>() else {
                    return false;
                };
                idx = c.index();
                cur_plan = proj.input().as_ref();
            } else if let Some(bw) = cur_plan.downcast_ref::<BoundedWindowAggExec>() {
                let input_len = bw.input().schema().fields().len();
                if idx < input_len {
                    cur_plan = bw.input().as_ref();
                } else {
                    return bw
                        .window_expr()
                        .get(idx - input_len)
                        .is_some_and(|we| is_physical_ranking_window_expr(we, overrides));
                }
            } else if let Some(w) = cur_plan.downcast_ref::<WindowAggExec>() {
                let input_len = w.input().schema().fields().len();
                if idx < input_len {
                    cur_plan = w.input().as_ref();
                } else {
                    return w
                        .window_expr()
                        .get(idx - input_len)
                        .is_some_and(|we| is_physical_ranking_window_expr(we, overrides));
                }
            } else if let Some(topk) = cur_plan.downcast_ref::<PartitionedTopKExec>() {
                let input_len = topk.input().schema().fields().len();
                if idx < input_len {
                    cur_plan = topk.input().as_ref();
                } else {
                    return idx == input_len;
                }
            } else if let Some(f) = cur_plan.downcast_ref::<FilterExec>() {
                if let Some(proj) = f.projection() {
                    let Some(&orig_idx) = proj.get(idx) else {
                        return false;
                    };
                    idx = orig_idx;
                }
                cur_plan = f.input().as_ref();
            } else if is_physical_schema_passthrough(cur_plan) {
                let Some(child) = cur_plan.children().first().copied() else {
                    return false;
                };
                cur_plan = child.as_ref();
            } else {
                return false;
            }
        }
        false
    }

    fn is_infallible_leaf(&self) -> bool {
        self.is::<PhysicalLiteral>() || self.is::<ScalarSubqueryExpr>()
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

fn decimal_binary_op_cannot_overflow<N: FallibleExprNode>(
    left: &N,
    l_dt: &DataType,
    op: Operator,
    right: &N,
    r_dt: &DataType,
    out_dt: &DataType,
) -> bool {
    let (Some((max_p, p1, s1)), Some((max_p2, p2, s2)), Some((max_p_out, p_out, s_out))) = (
        decimal_max_precision_and_shape(l_dt),
        decimal_max_precision_and_shape(r_dt),
        decimal_max_precision_and_shape(out_dt),
    ) else {
        return false;
    };
    if max_p != max_p2
        || max_p != max_p_out
        || s1 < 0
        || s2 < 0
        || s_out < 0
        || i32::from(p1) < i32::from(s1)
        || i32::from(p2) < i32::from(s2)
        || i32::from(p_out) < i32::from(s_out)
        || p_out > max_p
    {
        return false;
    }

    let operand_bounds =
        |operand: &N, dt: &DataType, p: u8, s: i8| -> Option<(bool, i32, i32, i32)> {
            let mut int_digits = i32::from(p) - i32::from(s);
            let mut max_total_digits = i32::from(p);
            let mut min_total_digits = 1;
            let mut is_zero = false;
            if let Some(sv) = operand.extract_literal()
                && let Ok(casted) = sv.cast_to(unwrap_dictionary_and_ree(dt))
            {
                if casted.is_null() {
                    return None;
                }
                if let Some((z, lit_int, lit_total)) = scalar_decimal_digit_bounds(&casted) {
                    is_zero = z;
                    int_digits = int_digits.min(lit_int);
                    max_total_digits = max_total_digits.min(lit_total);
                    min_total_digits = if z { 0 } else { lit_total };
                }
            }
            Some((is_zero, int_digits, max_total_digits, min_total_digits))
        };

    let Some((l_zero, int1, l_max_total, _)) = operand_bounds(left, l_dt, p1, s1) else {
        return true;
    };
    let Some((r_zero, int2, _, r_min_total)) = operand_bounds(right, r_dt, p2, s2) else {
        return true;
    };

    let out_int = i32::from(p_out) - i32::from(s_out);
    let s_out_i32 = i32::from(s_out);
    let max_p_i32 = i32::from(max_p);

    match op {
        Operator::Multiply => {
            if s_out_i32 != i32::from(s1) + i32::from(s2) || s_out_i32 > max_p_i32 {
                return false;
            }
            l_zero || r_zero || int1 + int2 <= out_int
        }
        Operator::Plus | Operator::Minus => {
            if s_out_i32 != i32::from(s1).max(i32::from(s2))
                || int1 + s_out_i32 > max_p_i32
                || int2 + s_out_i32 > max_p_i32
            {
                return false;
            }
            let needed_int = if l_zero {
                int2
            } else if r_zero {
                int1
            } else {
                int1.max(int2) + 1
            };
            needed_int <= out_int
        }
        Operator::Divide => {
            let expected_s_out = i32::from(s1.saturating_add(4)).min(max_p_i32);
            let mul_pow = s_out_i32 - i32::from(s1) + i32::from(s2);
            if r_zero || s_out_i32 != expected_s_out || mul_pow < 0 || mul_pow > max_p_i32 {
                return false;
            }
            let r_floor_pow10 = (r_min_total - 1).max(0);
            l_zero || l_max_total + mul_pow - r_floor_pow10 <= i32::from(p_out)
        }
        Operator::Modulo => {
            let expected_s_out = i32::from(s1).max(i32::from(s2));
            if r_zero
                || s_out_i32 != expected_s_out
                || (!l_zero && int1 + s_out_i32 > max_p_i32)
                || int2 + s_out_i32 > max_p_i32
            {
                return false;
            }
            l_zero || int1.min(int2) + s_out_i32 <= i32::from(p_out)
        }
        _ => false,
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

fn can_fail_rec<N: FallibleExprNode>(
    expr: &N,
    schema: &N::Schema,
    ansi_mode: bool,
    overrides: FallibilityOverrides,
    plan: Option<&N::Plan>,
    guards: &mut Vec<GuardKind<N>>,
    in_comparison_operand: bool,
    col_depth: u8,
) -> bool {
    let expr = expr.peel_alias();
    if expr.is_column() {
        if col_depth < 4
            && let Some(cur_plan) = plan
            && let Some((resolved_expr, child_schema, child_plan)) =
                expr.resolve_projected_column(schema, cur_plan)
        {
            let mut child_guards = Vec::new();
            return can_fail_rec::<N>(
                resolved_expr,
                child_schema,
                ansi_mode,
                overrides,
                Some(child_plan),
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
    if let Some(inner) = expr.as_try_cast() {
        return can_fail_rec(
            inner, schema, ansi_mode, overrides, plan, guards, false, col_depth,
        );
    }
    if let Some(cast) = expr.as_cast(schema) {
        if can_fail_rec(
            cast.inner, schema, ansi_mode, overrides, plan, guards, false, col_depth,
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
        if matches!(
            unwrap_dictionary_and_ree(dst_field.data_type()),
            DataType::Int32 | DataType::Int64
        ) && matches!(
            unwrap_dictionary_and_ree(src_field.data_type()),
            DataType::UInt64
        ) && cast.inner.is_ranking_window_output(schema, plan, overrides)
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
            inner, schema, ansi_mode, overrides, plan, guards, false, col_depth,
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
                b, schema, ansi_mode, overrides, plan, guards, false, col_depth,
            )
        {
            return true;
        }
        let saved_len = guards.len();
        let mut failed = false;
        for (w, t) in case_view.branches {
            if can_fail_rec(
                w, schema, ansi_mode, overrides, plan, guards, false, col_depth,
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
                t, schema, ansi_mode, overrides, plan, guards, false, col_depth,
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
                e, schema, ansi_mode, overrides, plan, guards, false, col_depth,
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
            plan,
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
            plan,
            guards,
            cmp_operand,
            col_depth,
        );
        let op_failed = if right_failed {
            true
        } else {
            match op {
                Operator::Divide | Operator::Modulo => {
                    if let (Ok(l_dt), Ok(r_dt), Ok(out_dt)) = (
                        left.data_type(schema),
                        right.data_type(schema),
                        expr.data_type(schema),
                    ) {
                        let l_raw = unwrap_dictionary_and_ree(&l_dt);
                        let r_raw = unwrap_dictionary_and_ree(&r_dt);
                        let out_raw = unwrap_dictionary_and_ree(&out_dt);
                        let divisor_safe =
                            matches!(
                                r_raw,
                                DataType::Float16 | DataType::Float32 | DataType::Float64
                            ) || right.extract_literal().is_some_and(is_safe_divisor_scalar)
                                || (!r_raw.is_signed_integer() && is_nullif_zero(right, schema))
                                || guards_prove_safe_divisor(right, r_raw, schema, guards);
                        if !divisor_safe
                            || matches!(l_raw, DataType::Duration(_) | DataType::Interval(_))
                            || matches!(out_raw, DataType::Duration(_) | DataType::Interval(_))
                        {
                            true
                        } else if decimal_precision_scale(out_raw).is_some()
                            || decimal_precision_scale(l_raw).is_some()
                            || decimal_precision_scale(r_raw).is_some()
                        {
                            !decimal_binary_op_cannot_overflow(
                                left, l_raw, op, right, r_raw, out_raw,
                            )
                        } else {
                            false
                        }
                    } else {
                        true
                    }
                }
                Operator::Plus | Operator::Minus | Operator::Multiply => {
                    if fail_on_overflow {
                        true
                    } else if let (Ok(l_dt), Ok(r_dt), Ok(out_dt)) = (
                        left.data_type(schema),
                        right.data_type(schema),
                        expr.data_type(schema),
                    ) {
                        let l_raw = unwrap_dictionary_and_ree(&l_dt);
                        let r_raw = unwrap_dictionary_and_ree(&r_dt);
                        let out_raw = unwrap_dictionary_and_ree(&out_dt);
                        let is_checked_temporal =
                            matches!(l_raw, DataType::Duration(_) | DataType::Interval(_))
                                || matches!(r_raw, DataType::Duration(_) | DataType::Interval(_))
                                || matches!(out_raw, DataType::Duration(_) | DataType::Interval(_))
                                || (op == Operator::Minus
                                    && (matches!(l_raw, DataType::Timestamp(_, _))
                                        || matches!(r_raw, DataType::Timestamp(_, _))));
                        if is_checked_temporal {
                            true
                        } else if decimal_precision_scale(out_raw).is_some()
                            || decimal_precision_scale(l_raw).is_some()
                            || decimal_precision_scale(r_raw).is_some()
                        {
                            !decimal_binary_op_cannot_overflow(
                                left, l_raw, op, right, r_raw, out_raw,
                            )
                        } else {
                            false
                        }
                    } else {
                        true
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
                    plan,
                    guards,
                    in_comparison_operand,
                    col_depth,
                )
            });
        }
        for arg in args {
            if can_fail_rec(
                arg, schema, ansi_mode, overrides, plan, guards, false, col_depth,
            ) {
                return true;
            }
        }
        let peeled = peel_udf_wrappers(func);
        let mut arg_types = Vec::with_capacity(args.len());
        let mut scalar_args = Vec::with_capacity(args.len());
        for arg in args {
            arg_types.push(arg.data_type(schema).unwrap_or(DataType::Null));
            scalar_args.push(arg.extract_literal());
        }
        let call_args = ScalarUdfFallibilityArgs {
            arg_types: &arg_types,
            scalar_args: &scalar_args,
            return_field: ret_field.as_deref(),
            ansi_mode,
        };
        if let Some(resolver) = overrides.scalar_udf
            && let Some(can_fail) = resolver(peeled, &call_args)
        {
            return can_fail;
        }
        return builtin_udf_can_fail(peeled);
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
            child, schema, ansi_mode, overrides, plan, guards, false, col_depth,
        )
    })
}

fn substitute_columns_once<'a, N>(
    expr: &N,
    outer_schema: &N::Schema,
    plan: &'a N::Plan,
) -> Option<(N, &'a N::Schema, &'a N::Plan)>
where
    N: FallibleExprNode + TreeNode + 'a,
{
    let mut target: Option<(&'a N::Schema, &'a N::Plan)> = None;
    let mut any_resolved = false;
    let mut mismatch = false;
    let transformed = expr
        .clone()
        .transform_up(|node| {
            if node.is_column() {
                if let Some((resolved, child_schema, child_plan)) =
                    node.resolve_projected_column(outer_schema, plan)
                {
                    if let Some((prev_schema, _)) = target {
                        if !std::ptr::eq(prev_schema, child_schema) {
                            mismatch = true;
                            return Ok(Transformed::no(node));
                        }
                    } else {
                        target = Some((child_schema, child_plan));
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
    let (child_schema, child_plan) = target?;
    Some((transformed.data, child_schema, child_plan))
}

fn expr_can_fail_with<N: FallibleExprNode + TreeNode>(
    expr: &N,
    schema: &N::Schema,
    ansi_mode: bool,
    overrides: FallibilityOverrides,
    plan: Option<&N::Plan>,
) -> bool {
    let mut guards = Vec::new();
    if let Some(mut cur_plan) = plan
        && let Some((mut cur_expr, mut cur_schema, next_plan)) =
            substitute_columns_once(expr, schema, cur_plan)
    {
        cur_plan = next_plan;
        if let Some((sub2, schema2, plan2)) =
            substitute_columns_once(&cur_expr, cur_schema, cur_plan)
        {
            cur_expr = sub2;
            cur_schema = schema2;
            cur_plan = plan2;
        }
        return can_fail_rec(
            &cur_expr,
            cur_schema,
            ansi_mode,
            overrides,
            Some(cur_plan),
            &mut guards,
            false,
            0,
        );
    }
    can_fail_rec(
        expr,
        schema,
        ansi_mode,
        overrides,
        plan,
        &mut guards,
        false,
        0,
    )
}

/// Evaluates whether logical `expr` can fail at runtime under `ansi_mode`, optionally resolving
/// projected and window columns through `input_plan`.
pub fn logical_expr_can_fail_with(
    expr: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    overrides: FallibilityOverrides,
    input_plan: Option<&LogicalPlan>,
) -> bool {
    expr_can_fail_with(expr, schema, ansi_mode, overrides, input_plan)
}

/// Evaluates whether physical `expr` can fail at runtime under `ansi_mode`, optionally resolving
/// projected and window columns through `input_plan`.
pub fn physical_expr_can_fail_with(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    overrides: FallibilityOverrides,
    input_plan: Option<&dyn ExecutionPlan>,
) -> bool {
    expr_can_fail_with(expr, schema, ansi_mode, overrides, input_plan)
}

/// Returns `true` if physical `expr` contains any volatile scalar function call
/// (ignoring transient [`SailBarrier`] compile-time markers).
pub fn physical_expr_is_volatile(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|node| {
        if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>() {
            return Ok(!sf.fun().inner().is::<SailBarrier>()
                && sf.fun().signature().volatility == Volatility::Volatile);
        }
        if let Some(hof) = node.downcast_ref::<HigherOrderFunctionExpr>() {
            return Ok(hof.fun().signature().volatility == Volatility::Volatile);
        }
        Ok(false)
    })
    .unwrap_or(false)
}

/// Conservative fallback for UDFs not handled by `overrides`
/// (matching Spark `Expression.scala:190`, where `isTotal` defaults to `false`).
fn builtin_udf_can_fail(udf: &ScalarUDF) -> bool {
    let inner = udf.inner();
    !(inner.is::<InputFileBlockStartFunc>()
        || inner.is::<InputFileBlockLengthFunc>()
        || inner.is::<NullIfFunc>())
}
