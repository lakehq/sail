// SPDX-License-Identifier: Apache-2.0

//! Explicit aggregate kernel plan constructed directly by aggregate factories without
//! intermediate expression trees or recipe extraction.

use std::sync::Arc;

use arrow_schema::{FieldRef, Schema as ArrowSchema};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_expr::AggregateUDF;

use crate::error::PlanResult;
use crate::kernel::scalar::{
    BoundExpr, KernelEnv, coerce_aggregate_udf_fields, coerce_bound_value_expr,
};

/// Direct, explicit specification of one built-in aggregate function and any optional filter or
/// post-aggregate projection.
#[derive(Debug, Clone)]
pub(crate) struct AggregatePlan {
    pub udf: Option<Arc<AggregateUDF>>,
    pub physical_args: Vec<Arc<dyn PhysicalExpr>>,
    pub distinct: bool,
    pub ignore_nulls: bool,
    pub extra_filter: Option<Arc<dyn PhysicalExpr>>,
    pub post_expr: Option<Arc<dyn PhysicalExpr>>,
    pub return_field: FieldRef,
    pub env: Option<KernelEnv>,
}

impl AggregatePlan {
    pub fn udf(
        udf: Arc<AggregateUDF>,
        args: Vec<BoundExpr>,
        distinct: bool,
        ignore_nulls: bool,
    ) -> PlanResult<Self> {
        Self::udf_with_filter(udf, args, distinct, ignore_nulls, None)
    }

    pub fn udf_with_filter(
        udf: Arc<AggregateUDF>,
        args: Vec<BoundExpr>,
        distinct: bool,
        ignore_nulls: bool,
        extra_filter: Option<BoundExpr>,
    ) -> PlanResult<Self> {
        let mut vals = Vec::with_capacity(args.len());
        let mut env: Option<KernelEnv> = None;
        for arg in args {
            let v = arg.into_value()?;
            if env.is_none() {
                env = v.env.clone();
            }
            vals.push(v);
        }
        let raw_fields: Vec<FieldRef> = vals.iter().map(|v| Arc::clone(&v.field)).collect();
        let coerced_fields = coerce_aggregate_udf_fields(&udf, &raw_fields)?;
        let mut physical_args = Vec::with_capacity(vals.len());
        for (idx, val) in vals.into_iter().enumerate() {
            physical_args.push(coerce_bound_value_expr(
                &env,
                &val,
                coerced_fields[idx].data_type(),
                udf.name(),
            )?);
        }
        let extra_filter_phys = match extra_filter {
            Some(f) => {
                let fv = f.into_value()?;
                if env.is_none() {
                    env = fv.env.clone();
                }
                Some(fv.expr)
            }
            None => None,
        };
        let return_field = udf.return_field(&coerced_fields)?;
        Ok(Self {
            udf: Some(udf),
            physical_args,
            distinct,
            ignore_nulls,
            extra_filter: extra_filter_phys,
            post_expr: None,
            return_field,
            env,
        })
    }

    pub fn constant(expr: BoundExpr) -> PlanResult<Self> {
        let val = expr.into_value()?;
        Ok(Self {
            udf: None,
            physical_args: Vec::new(),
            distinct: false,
            ignore_nulls: false,
            extra_filter: None,
            post_expr: Some(val.expr),
            return_field: val.field,
            env: val.env,
        })
    }

    /// Applies an explicit post-aggregate projection directly over the aggregate output column
    /// slot `__agg_result` (index 0).
    pub fn with_post<F>(mut self, f: F) -> PlanResult<Self>
    where
        F: FnOnce(BoundExpr) -> PlanResult<BoundExpr>,
    {
        let agg_col_field: FieldRef =
            Arc::new(self.return_field.as_ref().clone().with_name("__agg_result"));
        let post_schema = Arc::new(ArrowSchema::new(vec![Arc::clone(&agg_col_field)]));
        let post_env = match &self.env {
            Some(e) => KernelEnv::new(
                post_schema,
                Arc::clone(&e.session_timezone),
                e.operation_timestamp_microseconds,
            ),
            None => KernelEnv::new(post_schema, Arc::from("UTC"), 0),
        };
        let slot = BoundExpr::column_slot("__agg_result", 0, agg_col_field, post_env);
        let post_val = f(slot)?.into_value()?;
        self.post_expr = Some(post_val.expr);
        self.return_field = post_val.field;
        Ok(self)
    }
}
