// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::filter as arrow_filter;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::cast::as_boolean_array;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result, ScalarValue, internal_err};
use datafusion::logical_expr::expr::Alias;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, DistinctHandling, Expr, LogicalPlan, ReversedUDAF,
    Signature, Window, WindowFunctionDefinition,
};

/// Wraps an [`AggregateUDF`] so a trailing boolean `FILTER (WHERE ...)` predicate is
/// passed as the final physical argument of the window aggregate expression.
///
/// Keeping `WindowFunctionParams.filter` intact during logical resolution and logical
/// optimization preserves `EXPLAIN`, `OptimizeProjections`, `TypeCoercion`, and
/// `ShortCircuit` semantics, while lowering to [`FilteredAggregateUDF`] right before
/// physical planning ensures DataFusion's `WindowExpr::all_expressions()`,
/// `WindowAggExec::apply_expressions()`, `SlidingAggregateWindowExpr::with_new_expressions()`,
/// and Sail's distributed `ExtendedAggregateUdf` protobuf codec all preserve the filter
/// without losing unfiltered `NULL` semantics (`mode`, `RESPECT NULLS`, `count(*)`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FilteredAggregateUDF {
    inner: Arc<AggregateUDF>,
    signature: Signature,
}

impl FilteredAggregateUDF {
    pub fn new(inner: Arc<AggregateUDF>) -> Self {
        let signature = Signature::user_defined(inner.signature().volatility);
        Self { inner, signature }
    }

    pub fn wrap(inner: Arc<AggregateUDF>) -> Arc<AggregateUDF> {
        Arc::new(AggregateUDF::new_from_impl(Self::new(inner)))
    }

    pub fn inner(&self) -> &Arc<AggregateUDF> {
        &self.inner
    }
}

fn strip_filter_accumulator_args(acc_args: AccumulatorArgs) -> Result<AccumulatorArgs> {
    let Some((_filter_expr, inner_exprs)) = acc_args.exprs.split_last() else {
        return internal_err!("FilteredAggregateUDF requires a trailing boolean filter");
    };
    let Some((_filter_field, inner_fields)) = acc_args.expr_fields.split_last() else {
        return internal_err!("FilteredAggregateUDF requires a trailing boolean filter");
    };
    Ok(AccumulatorArgs {
        exprs: inner_exprs,
        expr_fields: inner_fields,
        ..acc_args
    })
}

impl AggregateUDFImpl for FilteredAggregateUDF {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let Some((_filter_type, inner_types)) = arg_types.split_last() else {
            return internal_err!("FilteredAggregateUDF requires a trailing boolean filter");
        };
        let dummy_fields: Vec<FieldRef> = inner_types
            .iter()
            .map(|dt| Arc::new(Field::new("arg", dt.clone(), true)))
            .collect();
        let mut coerced: Vec<DataType> = fields_with_udf(&dummy_fields, self.inner.as_ref())?
            .into_iter()
            .map(|f| f.data_type().clone())
            .collect();
        coerced.push(DataType::Boolean);
        Ok(coerced)
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let Some((_filter_type, inner_types)) = arg_types.split_last() else {
            return internal_err!("FilteredAggregateUDF requires a trailing boolean filter");
        };
        self.inner.return_type(inner_types)
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let Some((_filter_field, inner_fields)) = arg_fields.split_last() else {
            return internal_err!("FilteredAggregateUDF requires a trailing boolean filter");
        };
        self.inner.return_field(inner_fields)
    }

    #[expect(deprecated)]
    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let inner = self
            .inner
            .accumulator(strip_filter_accumulator_args(acc_args)?)?;
        Ok(Box::new(FilteredAccumulator { inner }))
    }

    fn create_sliding_accumulator(
        &self,
        acc_args: AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>> {
        let inner = self
            .inner
            .create_sliding_accumulator(strip_filter_accumulator_args(acc_args)?)?;
        Ok(Box::new(FilteredAccumulator { inner }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let Some((_filter_field, inner_fields)) = args.input_fields.split_last() else {
            return internal_err!("FilteredAggregateUDF requires a trailing boolean filter");
        };
        self.inner.state_fields(StateFieldsArgs {
            input_fields: inner_fields,
            ..args
        })
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.order_sensitivity()
    }

    fn with_beneficial_ordering(
        self: Arc<Self>,
        beneficial_ordering: bool,
    ) -> Result<Option<Arc<dyn AggregateUDFImpl>>> {
        Ok(self
            .inner
            .as_ref()
            .clone()
            .with_beneficial_ordering(beneficial_ordering)?
            .map(|updated| Arc::new(Self::new(Arc::new(updated))) as Arc<dyn AggregateUDFImpl>))
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        match self.inner.reverse_udf() {
            ReversedUDAF::NotSupported => ReversedUDAF::NotSupported,
            ReversedUDAF::Identical => ReversedUDAF::Identical,
            ReversedUDAF::Reversed(rev) => ReversedUDAF::Reversed(Self::wrap(rev)),
        }
    }

    fn is_descending(&self) -> Option<bool> {
        self.inner.is_descending()
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.inner.default_value(data_type)
    }

    fn supports_null_handling_clause(&self) -> bool {
        self.inner.supports_null_handling_clause()
    }

    fn supports_within_group_clause(&self) -> bool {
        self.inner.supports_within_group_clause()
    }

    fn distinct_handling(&self) -> DistinctHandling {
        self.inner.distinct_handling()
    }
}

#[derive(Debug)]
struct FilteredAccumulator {
    inner: Box<dyn Accumulator>,
}

impl FilteredAccumulator {
    fn filter_values(values: &[ArrayRef]) -> Result<Option<Vec<ArrayRef>>> {
        let Some((filter_arr, inner_values)) = values.split_last() else {
            return internal_err!("FilteredAccumulator expects trailing filter column");
        };
        let mask = as_boolean_array(filter_arr)?;
        let true_count = mask.true_count();
        if true_count == 0 {
            return Ok(None);
        }
        if true_count == mask.len() {
            return Ok(Some(inner_values.to_vec()));
        }
        let filtered = inner_values
            .iter()
            .map(|arr| arrow_filter(arr.as_ref(), mask).map_err(DataFusionError::from))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(filtered))
    }
}

impl Accumulator for FilteredAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if let Some(filtered) = Self::filter_values(values)? {
            self.inner.update_batch(&filtered)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.inner.evaluate()
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.inner.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.merge_batch(states)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if let Some(filtered) = Self::filter_values(values)? {
            self.inner.retract_batch(&filtered)?;
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.supports_retract_batch()
    }
}

fn lower_window_expr_filters(expr: Expr) -> Result<Transformed<Expr>> {
    expr.transform_up(|node| match node {
        Expr::WindowFunction(mut wf)
            if wf.params.filter.is_some()
                && matches!(wf.fun, WindowFunctionDefinition::AggregateUDF(_)) =>
        {
            let WindowFunctionDefinition::AggregateUDF(ref udaf) = wf.fun else {
                return Ok(Transformed::no(Expr::WindowFunction(wf)));
            };
            let Some(filter) = wf.params.filter.take() else {
                return Ok(Transformed::no(Expr::WindowFunction(wf)));
            };
            wf.fun = WindowFunctionDefinition::AggregateUDF(FilteredAggregateUDF::wrap(
                Arc::clone(udaf),
            ));
            wf.params.args.push(*filter);
            Ok(Transformed::yes(Expr::WindowFunction(wf)))
        }
        other => Ok(Transformed::no(other)),
    })
}

/// Lowers `Expr::WindowFunction` `WindowFunctionParams.filter` into [`FilteredAggregateUDF`]
/// right before physical planning while preserving output column names and schema metadata.
pub fn rewrite_filtered_window_aggregates(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::Window(window) => {
            let has_filtered_agg = window.window_expr.iter().any(|e| {
                e.exists(|sub| {
                    Ok(matches!(
                        sub,
                        Expr::WindowFunction(wf)
                            if wf.params.filter.is_some()
                                && matches!(wf.fun, WindowFunctionDefinition::AggregateUDF(_))
                    ))
                })
                .unwrap_or(false)
            });
            if !has_filtered_agg {
                return Ok(Transformed::no(LogicalPlan::Window(window)));
            }
            let input_len = window.input.schema().fields().len();
            let mut new_window_expr = Vec::with_capacity(window.window_expr.len());
            for (idx, expr) in window.window_expr.into_iter().enumerate() {
                let schema_idx = input_len + idx;
                if schema_idx >= window.schema.fields().len() {
                    return internal_err!(
                        "Window schema index {schema_idx} out of bounds (len {})",
                        window.schema.fields().len()
                    );
                }
                let (qualifier, field) = window.schema.qualified_field(schema_idx);
                let field_name = field.name().clone();
                let qualifier = qualifier.cloned();
                let rewritten = match expr {
                    Expr::Alias(Alias {
                        expr: inner,
                        relation,
                        name,
                        metadata,
                    }) => {
                        let lowered = lower_window_expr_filters(*inner)?.data;
                        Expr::Alias(Alias {
                            expr: Box::new(lowered),
                            relation,
                            name,
                            metadata,
                        })
                    }
                    other => {
                        let lowered = lower_window_expr_filters(other)?;
                        if lowered.transformed {
                            lowered.data.alias_qualified(qualifier, field_name)
                        } else {
                            lowered.data
                        }
                    }
                };
                new_window_expr.push(rewritten);
            }
            Ok(Transformed::yes(LogicalPlan::Window(Window::try_new(
                new_window_expr,
                window.input,
            )?)))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|res| res.data)
}
