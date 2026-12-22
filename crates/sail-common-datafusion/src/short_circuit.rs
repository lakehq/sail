// SPDX-License-Identifier: Apache-2.0

//! Strict left-to-right short-circuit physical boolean expression (`AND` / `OR`).
//!
//! Upstream DataFusion's `BinaryExpr` only pre-filters rows before evaluating a fallible RHS
//! when the undecided fraction is `<= 20%` (`PRE_SELECTION_THRESHOLD`), and skips pre-selection
//! for `OR` whenever `lhs.null_count() > 0`. [`ShortCircuitBinaryExpr`] always evaluates `left`
//! once, filters out all decided rows unconditionally before evaluating `right` at most once,
//! and avoids duplicating expressions in `CASE` trees.

use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, BooleanBufferBuilder, NullBufferBuilder, new_empty_array};
use arrow::buffer::BooleanBuffer;
use arrow::compute::kernels::boolean::{and_kleene, or_kleene};
use arrow::compute::{filter, filter_record_batch};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use datafusion_common::cast::as_boolean_array;
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::{ColumnarValue, Operator};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::BinaryExpr;

/// Physical boolean `AND`/`OR` expression that unconditionally short-circuits decided rows
/// before evaluating `right`.
///
/// - When `null_as_false == true` (only valid with `Operator::And` on the top-level `AND`-spine
///   of a 2-valued filter such as `FilterExec` or `JoinFilter`), both `false` and `NULL` rows in
///   `left` short-circuit to `false` without evaluating `right` (matching Spark's
///   `FilterExec::splitConjunctivePredicates`).
/// - When `null_as_false == false`, exact 3-valued Kleene `AND`/`OR` semantics are preserved
///   (matching Spark's `And.eval` / `Or.eval`).
#[derive(Debug, Clone)]
pub struct ShortCircuitBinaryExpr {
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
    null_as_false: bool,
}

impl ShortCircuitBinaryExpr {
    pub fn try_new(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
        null_as_false: bool,
    ) -> Result<Self> {
        if !matches!(op, Operator::And | Operator::Or) {
            return internal_err!("ShortCircuitBinaryExpr only supports AND/OR, got {op}");
        }
        if null_as_false && op != Operator::And {
            return internal_err!("ShortCircuitBinaryExpr null_as_false is only valid for AND");
        }
        Ok(Self {
            left,
            op,
            right,
            null_as_false,
        })
    }

    pub fn left(&self) -> &Arc<dyn PhysicalExpr> {
        &self.left
    }

    pub fn op(&self) -> Operator {
        self.op
    }

    pub fn right(&self) -> &Arc<dyn PhysicalExpr> {
        &self.right
    }

    pub fn null_as_false(&self) -> bool {
        self.null_as_false
    }
}

impl PartialEq for ShortCircuitBinaryExpr {
    fn eq(&self, other: &Self) -> bool {
        self.op == other.op
            && self.null_as_false == other.null_as_false
            && self.left.eq(&other.left)
            && self.right.eq(&other.right)
    }
}

impl Eq for ShortCircuitBinaryExpr {}

impl Hash for ShortCircuitBinaryExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.left.hash(state);
        self.op.hash(state);
        self.right.hash(state);
        self.null_as_false.hash(state);
    }
}

fn child_precedence(expr: &dyn PhysicalExpr) -> Option<u8> {
    if let Some(child) = expr.downcast_ref::<BinaryExpr>() {
        Some(child.op().precedence())
    } else {
        expr.downcast_ref::<ShortCircuitBinaryExpr>()
            .map(|child| child.op.precedence())
    }
}

impl Display for ShortCircuitBinaryExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let precedence = self.op.precedence();
        let write_child = |f: &mut Formatter<'_>, expr: &dyn PhysicalExpr| -> std::fmt::Result {
            if let Some(p) = child_precedence(expr)
                && (p == 0 || p < precedence)
            {
                write!(f, "({expr})")
            } else {
                write!(f, "{expr}")
            }
        };
        write_child(f, self.left.as_ref())?;
        write!(f, " {} ", self.op)?;
        write_child(f, self.right.as_ref())
    }
}

#[inline]
fn normalize_boolean_rhs(rhs: ColumnarValue) -> Result<ColumnarValue> {
    match rhs {
        ColumnarValue::Scalar(ScalarValue::Null) => {
            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)))
        }
        ColumnarValue::Scalar(ScalarValue::Boolean(_)) => Ok(rhs),
        ColumnarValue::Array(arr) => {
            let _ = as_boolean_array(&arr)?;
            Ok(ColumnarValue::Array(arr))
        }
        other => internal_err!(
            "ShortCircuitBinaryExpr expected Boolean RHS, got {}",
            other.data_type()
        ),
    }
}

fn combine_kleene(op: Operator, lhs: &BooleanArray, rhs: &BooleanArray) -> Result<BooleanArray> {
    let out = match op {
        Operator::And => and_kleene(lhs, rhs)?,
        Operator::Or => or_kleene(lhs, rhs)?,
        other => return internal_err!("ShortCircuitBinaryExpr unexpected operator {other}"),
    };
    Ok(out)
}

fn scatter_boolean(
    selection: &BooleanArray,
    sub: &BooleanArray,
    fill_value: bool,
) -> Result<BooleanArray> {
    let len = selection.len();
    let mut vals = BooleanBufferBuilder::new(len);
    let sub_has_nulls = sub.null_count() > 0;
    let mut nulls = sub_has_nulls.then(|| NullBufferBuilder::new(len));
    let mut sub_idx = 0usize;
    for is_selected in selection.values().iter() {
        if is_selected {
            if sub_idx >= sub.len() {
                return internal_err!(
                    "ShortCircuitBinaryExpr scatter index {sub_idx} out of bounds for length {}",
                    sub.len()
                );
            }
            if sub_has_nulls {
                let valid = sub.is_valid(sub_idx);
                vals.append(valid && sub.value(sub_idx));
                if let Some(nb) = nulls.as_mut() {
                    nb.append(valid);
                }
            } else {
                vals.append(sub.value(sub_idx));
            }
            sub_idx += 1;
        } else {
            vals.append(fill_value);
            if let Some(nb) = nulls.as_mut() {
                nb.append_non_null();
            }
        }
    }
    Ok(BooleanArray::new(
        vals.finish(),
        nulls.and_then(|mut nb| nb.finish()),
    ))
}

fn scatter_sub_columnar(
    selection: BooleanArray,
    rhs_sub: ColumnarValue,
    fill_value: bool,
) -> Result<ColumnarValue> {
    match rhs_sub {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) => {
            if b == fill_value {
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(
                    fill_value,
                ))))
            } else if !fill_value {
                // fill_value == false, b == true => result matches selection directly.
                Ok(ColumnarValue::Array(Arc::new(selection)))
            } else {
                // fill_value == true, b == false => result is !selection.
                Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
                    !selection.values(),
                    None,
                ))))
            }
        }
        ColumnarValue::Scalar(ScalarValue::Boolean(None) | ScalarValue::Null) => {
            let len = selection.len();
            let vals = if fill_value {
                BooleanBuffer::new_set(len)
            } else {
                BooleanBuffer::new_unset(len)
            };
            // Decided rows (selection == false) are valid `fill_value`; undecided rows are NULL.
            let nulls = arrow::buffer::NullBuffer::new(!selection.values());
            Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
                vals,
                Some(nulls),
            ))))
        }
        ColumnarValue::Array(arr) => {
            let sub = as_boolean_array(&arr)?;
            Ok(ColumnarValue::Array(Arc::new(scatter_boolean(
                &selection, sub, fill_value,
            )?)))
        }
        other => internal_err!(
            "ShortCircuitBinaryExpr expected Boolean RHS, got {}",
            other.data_type()
        ),
    }
}

impl PhysicalExpr for ShortCircuitBinaryExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        Ok(self.left.nullable(input_schema)? || self.right.nullable(input_schema)?)
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let precedence = self.op.precedence();
        let write_child = |f: &mut Formatter<'_>, expr: &dyn PhysicalExpr| -> std::fmt::Result {
            if let Some(p) = child_precedence(expr)
                && (p == 0 || p < precedence)
            {
                write!(f, "(")?;
                expr.fmt_sql(f)?;
                write!(f, ")")
            } else {
                expr.fmt_sql(f)
            }
        };
        write_child(f, self.left.as_ref())?;
        write!(f, " {} ", self.op)?;
        write_child(f, self.right.as_ref())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Boolean)));
        }

        let short_val = matches!(self.op, Operator::Or);
        let lhs = self.left.evaluate(batch)?;

        match lhs {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) => {
                if b == short_val {
                    Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(short_val))))
                } else {
                    normalize_boolean_rhs(self.right.evaluate(batch)?)
                }
            }
            ColumnarValue::Scalar(ScalarValue::Boolean(None) | ScalarValue::Null) => {
                if self.null_as_false {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))));
                }
                match self.right.evaluate(batch)? {
                    ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) if b == short_val => {
                        Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(short_val))))
                    }
                    ColumnarValue::Scalar(ScalarValue::Boolean(_) | ScalarValue::Null) => {
                        Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)))
                    }
                    ColumnarValue::Array(rhs_arr) => {
                        let null_lhs = BooleanArray::new_null(num_rows);
                        Ok(ColumnarValue::Array(Arc::new(combine_kleene(
                            self.op,
                            &null_lhs,
                            as_boolean_array(&rhs_arr)?,
                        )?)))
                    }
                    other => internal_err!(
                        "ShortCircuitBinaryExpr expected Boolean RHS, got {}",
                        other.data_type()
                    ),
                }
            }
            ColumnarValue::Array(lhs_arr) => {
                let lhs_bool = as_boolean_array(&lhs_arr)?;
                let len = lhs_bool.len();
                let undecided_buf = if self.null_as_false {
                    match lhs_bool.nulls() {
                        Some(nulls) => lhs_bool.values() & nulls.inner(),
                        None => lhs_bool.values().clone(),
                    }
                } else {
                    match (self.op, lhs_bool.nulls()) {
                        (Operator::And, None) => lhs_bool.values().clone(),
                        (Operator::And, Some(nulls)) => lhs_bool.values() | &!nulls.inner(),
                        (Operator::Or, None) => !lhs_bool.values(),
                        (Operator::Or, Some(nulls)) => &(!lhs_bool.values()) | &(!nulls.inner()),
                        _ => {
                            return internal_err!(
                                "ShortCircuitBinaryExpr unexpected operator {}",
                                self.op
                            );
                        }
                    }
                };

                let undecided_count = undecided_buf.count_set_bits();
                if undecided_count == 0 {
                    if self.null_as_false {
                        return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))));
                    }
                    return Ok(ColumnarValue::Array(lhs_arr));
                }

                let lhs_undecided_has_nulls = !self.null_as_false && lhs_bool.null_count() > 0;
                if undecided_count == len {
                    let rhs = self.right.evaluate(batch)?;
                    if !lhs_undecided_has_nulls {
                        return normalize_boolean_rhs(rhs);
                    }
                    return match rhs {
                        ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) if b == short_val => {
                            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(short_val))))
                        }
                        ColumnarValue::Scalar(ScalarValue::Boolean(Some(_))) => {
                            Ok(ColumnarValue::Array(lhs_arr))
                        }
                        ColumnarValue::Scalar(ScalarValue::Boolean(None) | ScalarValue::Null) => {
                            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)))
                        }
                        ColumnarValue::Array(rhs_arr) => Ok(ColumnarValue::Array(Arc::new(
                            combine_kleene(self.op, lhs_bool, as_boolean_array(&rhs_arr)?)?,
                        ))),
                        other => internal_err!(
                            "ShortCircuitBinaryExpr expected Boolean RHS, got {}",
                            other.data_type()
                        ),
                    };
                }

                let selection = BooleanArray::new(undecided_buf, None);
                let filtered_batch = filter_record_batch(batch, &selection)?;
                let rhs_sub = self.right.evaluate(&filtered_batch)?;
                if !lhs_undecided_has_nulls {
                    return scatter_sub_columnar(selection, rhs_sub, short_val);
                }

                let lhs_filtered = filter(&lhs_arr, &selection)?;
                let rhs_filtered = match rhs_sub {
                    ColumnarValue::Scalar(ScalarValue::Null) => {
                        Arc::new(BooleanArray::new_null(undecided_count))
                    }
                    other => other.into_array(undecided_count)?,
                };
                let combined = combine_kleene(
                    self.op,
                    as_boolean_array(&lhs_filtered)?,
                    as_boolean_array(&rhs_filtered)?,
                )?;
                Ok(ColumnarValue::Array(Arc::new(scatter_boolean(
                    &selection, &combined, short_val,
                )?)))
            }
            other => internal_err!(
                "ShortCircuitBinaryExpr expected Boolean LHS, got {}",
                other.data_type()
            ),
        }
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.left, &self.right]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let mut iter = children.into_iter();
        let (Some(left), Some(right), None) = (iter.next(), iter.next(), iter.next()) else {
            return internal_err!("ShortCircuitBinaryExpr requires exactly 2 children");
        };
        Ok(Arc::new(Self::try_new(
            left,
            self.op,
            right,
            self.null_as_false,
        )?))
    }
}
