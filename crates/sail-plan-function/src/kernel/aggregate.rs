// SPDX-License-Identifier: Apache-2.0

//! Explicit aggregate kernel plan constructed directly by aggregate factories without
//! intermediate expression trees or recipe extraction.

use std::sync::Arc;

use arrow_schema::{FieldRef, Schema};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_expr::AggregateUDF;

use crate::error::PlanFunctionResult;
use crate::kernel::scalar::{
    BoundExpr, KernelEnv, coerce_aggregate_udf_fields, coerce_bound_value_expr,
};

/// Direct, explicit specification of one built-in aggregate function and any optional filter or
/// post-aggregate projection.
#[derive(Debug, Clone)]
pub(crate) struct AggregatePlan {
    pub(crate) udf: Option<Arc<AggregateUDF>>,
    pub(crate) physical_arguments: Vec<Arc<dyn PhysicalExpr>>,
    pub(crate) distinct: bool,
    pub(crate) ignore_nulls: bool,
    pub(crate) extra_filter: Option<Arc<dyn PhysicalExpr>>,
    pub(crate) post_expression: Option<Arc<dyn PhysicalExpr>>,
    pub(crate) return_field: FieldRef,
    pub(crate) env: Option<KernelEnv>,
}

impl AggregatePlan {
    pub(crate) fn udf(
        udf: Arc<AggregateUDF>,
        args: Vec<BoundExpr>,
        distinct: bool,
        ignore_nulls: bool,
    ) -> PlanFunctionResult<Self> {
        Self::udf_with_filter(udf, args, distinct, ignore_nulls, None)
    }

    pub(crate) fn udf_with_filter(
        udf: Arc<AggregateUDF>,
        args: Vec<BoundExpr>,
        distinct: bool,
        ignore_nulls: bool,
        extra_filter: Option<BoundExpr>,
    ) -> PlanFunctionResult<Self> {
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
        let mut physical_arguments = Vec::with_capacity(vals.len());
        for (idx, val) in vals.into_iter().enumerate() {
            physical_arguments.push(coerce_bound_value_expr(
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
                Some(fv.expression)
            }
            None => None,
        };
        let return_field = udf.return_field(&coerced_fields)?;
        Ok(Self {
            udf: Some(udf),
            physical_arguments,
            distinct,
            ignore_nulls,
            extra_filter: extra_filter_phys,
            post_expression: None,
            return_field,
            env,
        })
    }

    pub(crate) fn constant(expr: BoundExpr) -> PlanFunctionResult<Self> {
        let val = expr.into_value()?;
        Ok(Self {
            udf: None,
            physical_arguments: Vec::new(),
            distinct: false,
            ignore_nulls: false,
            extra_filter: None,
            post_expression: Some(val.expression),
            return_field: val.field,
            env: val.env,
        })
    }

    /// Applies an explicit post-aggregate projection directly over the aggregate output column
    /// slot `__agg_result` (index 0).
    pub(crate) fn with_post<F>(mut self, f: F) -> PlanFunctionResult<Self>
    where
        F: FnOnce(BoundExpr) -> PlanFunctionResult<BoundExpr>,
    {
        let agg_col_field: FieldRef =
            Arc::new(self.return_field.as_ref().clone().with_name("__agg_result"));
        let post_schema = Arc::new(Schema::new(vec![Arc::clone(&agg_col_field)]));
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
        self.post_expression = Some(post_val.expression);
        self.return_field = post_val.field;
        Ok(self)
    }
}
