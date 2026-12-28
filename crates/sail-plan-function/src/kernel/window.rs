// SPDX-License-Identifier: Apache-2.0

//! Explicit window kernel plan constructed directly by window factories without
//! intermediate expression trees or recipe extraction.

use std::sync::Arc;

use arrow_schema::{Field, FieldRef, Schema as ArrowSchema};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_expr::WindowFunctionDefinition;

use crate::error::PlanResult;
use crate::kernel::scalar::{
    BoundExpr, KernelEnv, coerce_aggregate_udf_fields, coerce_bound_value_expr,
    coerce_window_udf_fields,
};

/// Direct, explicit specification of one built-in window function and any optional post-window
/// projection.
#[derive(Debug, Clone)]
pub(crate) struct WindowPlan {
    pub fun: Option<WindowFunctionDefinition>,
    pub physical_args: Vec<Arc<dyn PhysicalExpr>>,
    pub distinct: bool,
    pub ignore_nulls: bool,
    pub post_expr: Option<Arc<dyn PhysicalExpr>>,
    pub return_field: FieldRef,
    pub env: Option<KernelEnv>,
}

impl WindowPlan {
    pub fn udf(
        fun: WindowFunctionDefinition,
        args: Vec<BoundExpr>,
        distinct: bool,
        ignore_nulls: bool,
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
        let (coerced_fields, return_field) = match &fun {
            WindowFunctionDefinition::WindowUDF(udwf) => {
                let coerced = coerce_window_udf_fields(udwf, &raw_fields)?;
                let ret = udwf.field(datafusion_expr::function::WindowUDFFieldArgs::new(
                    &coerced,
                    udwf.name(),
                ))?;
                (coerced, ret)
            }
            WindowFunctionDefinition::AggregateUDF(udaf) => {
                let coerced = coerce_aggregate_udf_fields(udaf, &raw_fields)?;
                let ret = udaf.return_field(&coerced)?;
                (coerced, ret)
            }
        };
        let mut physical_args = Vec::with_capacity(vals.len());
        let label = fun.name();
        for (idx, val) in vals.into_iter().enumerate() {
            physical_args.push(coerce_bound_value_expr(
                &env,
                &val,
                coerced_fields[idx].data_type(),
                label,
            )?);
        }
        Ok(Self {
            fun: Some(fun),
            physical_args,
            distinct,
            ignore_nulls,
            post_expr: None,
            return_field,
            env,
        })
    }

    pub fn constant(expr: BoundExpr) -> PlanResult<Self> {
        let val = expr.into_value()?;
        Ok(Self {
            fun: None,
            physical_args: Vec::new(),
            distinct: false,
            ignore_nulls: false,
            post_expr: Some(val.expr),
            return_field: val.field,
            env: val.env,
        })
    }

    /// Applies an explicit post-window projection directly over the window output column slot
    /// `__win_result` (index 0).
    pub fn with_post<F>(mut self, f: F) -> PlanResult<Self>
    where
        F: FnOnce(BoundExpr) -> PlanResult<BoundExpr>,
    {
        let win_col_field: FieldRef = Arc::new(
            Field::new(
                "__win_result",
                self.return_field.data_type().clone(),
                self.return_field.is_nullable(),
            )
            .with_metadata(self.return_field.metadata().clone()),
        );
        let post_schema = Arc::new(ArrowSchema::new(vec![Arc::clone(&win_col_field)]));
        let post_env = match &self.env {
            Some(e) => KernelEnv::new(
                post_schema,
                Arc::clone(&e.session_timezone),
                e.operation_timestamp_microseconds,
            ),
            None => KernelEnv::new(post_schema, Arc::from("UTC"), 0),
        };
        let slot = BoundExpr::column_slot("__win_result", 0, win_col_field, post_env);
        let post_val = f(slot)?.into_value()?;
        self.post_expr = Some(post_val.expr);
        self.return_field = post_val.field;
        Ok(self)
    }
}
