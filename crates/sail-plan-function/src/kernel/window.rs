// SPDX-License-Identifier: Apache-2.0

//! Explicit window kernel plan constructed directly by window factories without
//! intermediate expression trees or recipe extraction.

use std::sync::Arc;

use arrow_schema::{Field, FieldRef, Schema};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_expr::WindowFunctionDefinition;
use datafusion_expr::function::WindowUDFFieldArgs;

use crate::error::PlanFunctionResult;
use crate::kernel::scalar::{
    BoundExpr, KernelEnv, coerce_aggregate_udf_fields, coerce_bound_value_expr,
    coerce_window_udf_fields,
};

/// Direct, explicit specification of one built-in window function and any optional post-window
/// projection.
#[derive(Debug, Clone)]
pub(crate) struct WindowPlan {
    pub(crate) fun: Option<WindowFunctionDefinition>,
    pub(crate) physical_arguments: Vec<Arc<dyn PhysicalExpr>>,
    pub(crate) distinct: bool,
    pub(crate) ignore_nulls: bool,
    pub(crate) post_expression: Option<Arc<dyn PhysicalExpr>>,
    pub(crate) return_field: FieldRef,
    pub(crate) env: Option<KernelEnv>,
}

impl WindowPlan {
    pub(crate) fn udf(
        fun: WindowFunctionDefinition,
        args: Vec<BoundExpr>,
        distinct: bool,
        ignore_nulls: bool,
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
        let (coerced_fields, return_field) = match &fun {
            WindowFunctionDefinition::WindowUDF(udwf) => {
                let coerced = coerce_window_udf_fields(udwf, &raw_fields)?;
                let ret = udwf.field(WindowUDFFieldArgs::new(&coerced, udwf.name()))?;
                (coerced, ret)
            }
            WindowFunctionDefinition::AggregateUDF(udaf) => {
                let coerced = coerce_aggregate_udf_fields(udaf, &raw_fields)?;
                let ret = udaf.return_field(&coerced)?;
                (coerced, ret)
            }
        };
        let mut physical_arguments = Vec::with_capacity(vals.len());
        let label = fun.name();
        for (idx, val) in vals.into_iter().enumerate() {
            physical_arguments.push(coerce_bound_value_expr(
                &env,
                &val,
                coerced_fields[idx].data_type(),
                label,
            )?);
        }
        Ok(Self {
            fun: Some(fun),
            physical_arguments,
            distinct,
            ignore_nulls,
            post_expression: None,
            return_field,
            env,
        })
    }

    pub(crate) fn constant(expr: BoundExpr) -> PlanFunctionResult<Self> {
        let val = expr.into_value()?;
        Ok(Self {
            fun: None,
            physical_arguments: Vec::new(),
            distinct: false,
            ignore_nulls: false,
            post_expression: Some(val.expression),
            return_field: val.field,
            env: val.env,
        })
    }

    /// Applies an explicit post-window projection directly over the window output column slot
    /// `__win_result` (index 0).
    pub(crate) fn with_post<F>(mut self, f: F) -> PlanFunctionResult<Self>
    where
        F: FnOnce(BoundExpr) -> PlanFunctionResult<BoundExpr>,
    {
        let win_col_field: FieldRef = Arc::new(
            Field::new(
                "__win_result",
                self.return_field.data_type().clone(),
                self.return_field.is_nullable(),
            )
            .with_metadata(self.return_field.metadata().clone()),
        );
        let post_schema = Arc::new(Schema::new(vec![Arc::clone(&win_col_field)]));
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
        self.post_expression = Some(post_val.expression);
        self.return_field = post_val.field;
        Ok(self)
    }
}
