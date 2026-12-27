// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::sync::Arc;

use arrow::datatypes::{DataType, IntervalMonthDayNano};
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DFSchemaRef, DataFusionError, ScalarValue};
use datafusion_expr::expr::WindowFunctionParams;
use datafusion_expr::{
    AggregateUDF, ExprSchemable, WindowFrame, WindowFrameBound, WindowFrameUnits, cast, expr,
};
use sail_catalog::manager::CatalogManager;
use sail_common::spec::{self};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::metadata::field_spark_interval_metadata_raw;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_python_udf::cereal::pyspark_udf::PySparkUdfPayload;
use sail_python_udf::get_udf_name;
use sail_python_udf::udf::pyspark_udaf::{
    PySparkAggregateMode, PySparkGroupAggKind, PySparkGroupAggregateUDF,
};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, WinFunctionInput, get_null_treatment};
use crate::function::get_built_in_window_function;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_window(
        &self,
        window_function: spec::Expr,
        window: spec::Window,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let window = match window {
            spec::Window::Named(name) => state
                .get_window(name.as_ref())
                .ok_or_else(|| PlanError::analysis(format!("undefined window: {}", name.as_ref())))?
                .clone(),
            w => w,
        };

        let spec::Window::Unnamed {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } = window
        else {
            return Err(PlanError::analysis("named windows in window expressions"));
        };
        if !cluster_by.is_empty() {
            return Err(PlanError::unsupported(
                "CLUSTER BY clause in window expression",
            ));
        }
        let partition_by = self
            .resolve_expressions(partition_by, schema, state)
            .await?;
        // Spark treats literals as constants in ORDER BY window definition
        let sorts = self
            .resolve_sort_orders(order_by, false, schema, state)
            .await?;
        let window_frame = if let Some(frame) = frame {
            self.resolve_window_frame(frame, &sorts, schema, state)
                .await?
        } else {
            WindowFrame::new(if sorts.is_empty() {
                None
            } else {
                // TODO: should we use strict ordering or not?
                Some(false)
            })
        };
        let (window, function_name, argument_display_names, is_distinct) = match window_function {
            spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name,
                arguments,
                named_arguments,
                is_user_defined_function: false,
                is_internal: _,
                is_distinct,
                ignore_nulls,
                filter,
                // TODO: `window` and `window_function` both have an `order_by` field.
                //  Check: Which one should we use? Are they the same? Is one of them empty?
                order_by: None,
            }) => {
                let Ok(function_name) = <Vec<String>>::from(function_name).one() else {
                    return Err(PlanError::unsupported("qualified window function name"));
                };
                if !named_arguments.is_empty() {
                    return Err(PlanError::todo("named window function arguments"));
                }
                let canonical_function_name = function_name.to_ascii_lowercase();
                // `is_user_defined_function` is always false on the wire, so a registered
                // Python UDAF arrives here as `UnresolvedFunction`. Look it up in the
                // catalog before falling back to the built-in window function registry.
                let catalog_function = self
                    .ctx
                    .extension::<CatalogManager>()?
                    .get_function(&canonical_function_name)?;
                let registered_udaf = catalog_function.as_ref().and_then(|udf| {
                    udf.inner()
                        .downcast_ref::<PySparkUnresolvedUDF>()
                        .filter(|f| {
                            matches!(
                                f.eval_type(),
                                spec::PySparkUdfType::GroupedAggPandas
                                    | spec::PySparkUdfType::GroupedAggPandasIter
                                    | spec::PySparkUdfType::GroupedAggArrow
                                    | spec::PySparkUdfType::GroupedAggArrowIter
                                    | spec::PySparkUdfType::WindowAggPandas
                                    | spec::PySparkUdfType::WindowAggArrow
                            )
                        })
                });
                if let Some(udaf) = registered_udaf {
                    if filter.is_some() {
                        return Err(PlanError::analysis(format!(
                            "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The function `{function_name}` does not support FILTER clause."
                        )));
                    }
                    let (udaf, arguments, argument_display_names) = self
                        .resolve_registered_pyspark_udaf(
                            udaf,
                            &function_name,
                            arguments,
                            schema,
                            state,
                        )
                        .await?;
                    let window = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
                        fun: expr::WindowFunctionDefinition::AggregateUDF(udaf),
                        params: WindowFunctionParams {
                            args: arguments,
                            partition_by,
                            order_by: sorts,
                            window_frame,
                            filter: None,
                            null_treatment: get_null_treatment(None),
                            distinct: is_distinct,
                        },
                    }));
                    (window, function_name, argument_display_names, is_distinct)
                } else {
                    let filter = match filter {
                        Some(x) => Some(Box::new(validate_window_filter_expr(
                            self.resolve_expression(*x, schema, state).await?,
                            schema,
                        )?)),
                        None => None,
                    };
                    let (argument_display_names, arguments) = self
                        .resolve_expressions_and_names(arguments, schema, state)
                        .await?;
                    let resolved_window = get_built_in_window_function(&canonical_function_name)?(
                        WinFunctionInput {
                            arguments,
                            partition_by,
                            order_by: sorts,
                            window_frame,
                            ignore_nulls,
                            distinct: is_distinct,
                            filter,
                            function_context: FunctionContextInput {
                                argument_display_names: &argument_display_names,
                                plan_config: &self.config,
                                session_context: self.ctx,
                                schema,
                            },
                        },
                    )?;
                    (
                        resolved_window,
                        function_name,
                        argument_display_names,
                        is_distinct,
                    )
                }
            }
            spec::Expr::CommonInlineUserDefinedFunction(function) => {
                let mut scope = state.enter_config_scope();
                let state = scope.state();
                state.config_mut().arrow_allow_large_var_types = true;
                let spec::CommonInlineUserDefinedFunction {
                    function_name,
                    deterministic,
                    is_distinct,
                    arguments,
                    function,
                } = function;
                let function_name: String = function_name.into();
                let (arguments, kwargs) = Self::extract_kwargs(arguments);
                let (argument_display_names, arguments) = self
                    .resolve_expressions_and_names(arguments, schema, state)
                    .await?;
                let input_types: Vec<DataType> = arguments
                    .iter()
                    .map(|arg| arg.get_type(schema))
                    .collect::<Result<Vec<DataType>, DataFusionError>>(
                )?;
                let function = self.resolve_python_udf(function, state)?;
                let payload = PySparkUdfPayload::build(
                    &function.python_version,
                    &function.command,
                    function.eval_type,
                    &((0..arguments.len()).collect::<Vec<_>>()),
                    &input_types,
                    &kwargs,
                    &self.config.pyspark_udf_config,
                )?;
                let (function, arguments) = match function.eval_type {
                    spec::PySparkUdfType::GroupedAggPandas
                    | spec::PySparkUdfType::GroupedAggPandasIter
                    | spec::PySparkUdfType::GroupedAggArrow
                    | spec::PySparkUdfType::GroupedAggArrowIter
                    | spec::PySparkUdfType::WindowAggPandas
                    | spec::PySparkUdfType::WindowAggArrow => {
                        let kind = match function.eval_type {
                            spec::PySparkUdfType::GroupedAggArrow
                            | spec::PySparkUdfType::GroupedAggArrowIter
                            | spec::PySparkUdfType::WindowAggArrow => PySparkGroupAggKind::Arrow,
                            _ => PySparkGroupAggKind::Pandas,
                        };
                        // DataFusion requires at least one input to an aggregate function.
                        // For 0-arg UDFs inject a dummy Int64 literal; the accumulator strips it.
                        let actual_arg_count = arguments.len();
                        let (arguments, input_types) = if arguments.is_empty() {
                            (
                                vec![datafusion_expr::lit(0i64)],
                                vec![arrow::datatypes::DataType::Int64],
                            )
                        } else {
                            (arguments, input_types)
                        };
                        let udaf = PySparkGroupAggregateUDF::new(
                            kind,
                            PySparkAggregateMode::Window,
                            get_udf_name(&function_name, &payload),
                            payload,
                            deterministic,
                            argument_display_names.clone(),
                            input_types,
                            function.output_type,
                            self.config.pyspark_udf_config.clone(),
                            actual_arg_count,
                        );
                        let udaf = AggregateUDF::from(udaf);
                        (
                            expr::WindowFunctionDefinition::AggregateUDF(Arc::new(udaf)),
                            arguments,
                        )
                    }
                    _ => {
                        return Err(PlanError::invalid(
                            "invalid user-defined window function type",
                        ));
                    }
                };
                let window = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
                    fun: function,
                    params: WindowFunctionParams {
                        args: arguments,
                        partition_by,
                        order_by: sorts,
                        window_frame,
                        filter: None,
                        null_treatment: get_null_treatment(None),
                        distinct: is_distinct,
                    },
                }));
                (window, function_name, argument_display_names, false)
            }
            _ => {
                return Err(PlanError::invalid(format!(
                    "invalid window function expression: {window_function:?}"
                )));
            }
        };
        let service = self.ctx.extension::<PlanService>()?;
        let name = service.plan_formatter().function_to_string(
            function_name.as_str(),
            argument_display_names.iter().map(|x| x.as_str()).collect(),
            is_distinct,
        )?;
        Ok(NamedExpr::new(vec![name], window))
    }

    async fn resolve_registered_pyspark_udaf(
        &self,
        udaf: &PySparkUnresolvedUDF,
        function_name: &str,
        arguments: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(Arc<AggregateUDF>, Vec<expr::Expr>, Vec<String>)> {
        let mut scope = state.enter_config_scope();
        let state = scope.state();
        state.config_mut().arrow_allow_large_var_types = true;
        let (argument_display_names, arguments) = self
            .resolve_expressions_and_names(arguments, schema, state)
            .await?;
        let input_types: Vec<DataType> = arguments
            .iter()
            .map(|arg| arg.get_type(schema))
            .collect::<Result<Vec<DataType>, DataFusionError>>()?;
        let output_type = udaf.output_type().cloned().ok_or_else(|| {
            PlanError::internal(format!(
                "unresolved UDAF {function_name} has no return type"
            ))
        })?;
        let payload = PySparkUdfPayload::build(
            udaf.python_version(),
            udaf.command(),
            udaf.eval_type(),
            &((0..arguments.len()).collect::<Vec<_>>()),
            &input_types,
            &[],
            &self.config.pyspark_udf_config,
        )?;
        let kind = match udaf.eval_type() {
            spec::PySparkUdfType::GroupedAggArrow
            | spec::PySparkUdfType::GroupedAggArrowIter
            | spec::PySparkUdfType::WindowAggArrow => PySparkGroupAggKind::Arrow,
            _ => PySparkGroupAggKind::Pandas,
        };
        let actual_arg_count = arguments.len();
        let (arguments, input_types) = if arguments.is_empty() {
            (vec![datafusion_expr::lit(0i64)], vec![DataType::Int64])
        } else {
            (arguments, input_types)
        };
        let new_udaf = PySparkGroupAggregateUDF::new(
            kind,
            PySparkAggregateMode::Window,
            get_udf_name(function_name, &payload),
            payload,
            udaf.deterministic(),
            argument_display_names.clone(),
            input_types,
            output_type,
            self.config.pyspark_udf_config.clone(),
            actual_arg_count,
        );
        Ok((
            Arc::new(AggregateUDF::from(new_udaf)),
            arguments,
            argument_display_names,
        ))
    }

    async fn resolve_window_frame(
        &self,
        frame: spec::WindowFrame,
        order_by: &[expr::Sort],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<WindowFrame> {
        use spec::WindowFrameType;

        let spec::WindowFrame {
            frame_type,
            lower,
            upper,
        } = frame;

        let units = match frame_type {
            WindowFrameType::Row => WindowFrameUnits::Rows,
            WindowFrameType::Range => WindowFrameUnits::Range,
        };
        let (start, end) = match units {
            WindowFrameUnits::Rows | WindowFrameUnits::Groups => (
                self.resolve_window_boundary_offset(lower, schema, state)
                    .await?,
                self.resolve_window_boundary_offset(upper, schema, state)
                    .await?,
            ),
            WindowFrameUnits::Range => (
                self.resolve_window_boundary_value(lower, order_by, schema, state)
                    .await?,
                self.resolve_window_boundary_value(upper, order_by, schema, state)
                    .await?,
            ),
        };
        Ok(WindowFrame::new_bounds(units, start, end))
    }

    async fn resolve_window_boundary(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(ScalarValue, Option<spec::SparkIntervalMetadata>)> {
        if let spec::Expr::Literal(value) = expr {
            let interval = value.spark_interval_metadata()?;
            let scalar = self.resolve_literal(value, state)?;
            return Ok((scalar, interval));
        }
        let resolved = self.resolve_expression(expr, schema, state).await?;
        if let datafusion_expr::Expr::Literal(scalar, metadata) = resolved {
            let interval = metadata
                .as_ref()
                .and_then(|m| m.inner().get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY))
                .map(|value| spec::SparkIntervalMetadata::from_json(value))
                .transpose()?;
            return Ok((scalar, interval));
        }
        let interval = resolved
            .to_field(schema)
            .ok()
            .and_then(|(_, field)| field_spark_interval_metadata_raw(&field).map(str::to_owned))
            .map(|value| spec::SparkIntervalMetadata::from_json(&value))
            .transpose()?;
        let scalar = self.evaluate_constant_expr(resolved, schema).map_err(|e| {
            PlanError::invalid(format!(
                "window boundary must be a constant expression: {e}"
            ))
        })?;
        Ok((scalar, interval))
    }

    async fn resolve_window_boundary_offset(
        &self,
        value: spec::WindowFrameBoundary,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<WindowFrameBound> {
        match value {
            spec::WindowFrameBoundary::CurrentRow => Ok(WindowFrameBound::CurrentRow),
            spec::WindowFrameBoundary::UnboundedPreceding => {
                Ok(WindowFrameBound::Preceding(ScalarValue::UInt64(None)))
            }
            spec::WindowFrameBoundary::UnboundedFollowing => {
                Ok(WindowFrameBound::Following(ScalarValue::UInt64(None)))
            }
            spec::WindowFrameBoundary::Preceding(expr) => {
                let (value, _) = self.resolve_window_boundary(*expr, schema, state).await?;
                Ok(WindowFrameBound::Preceding(
                    value.cast_to(&DataType::UInt64)?,
                ))
            }
            spec::WindowFrameBoundary::Following(expr) => {
                let (value, _) = self.resolve_window_boundary(*expr, schema, state).await?;
                Ok(WindowFrameBound::Following(
                    value.cast_to(&DataType::UInt64)?,
                ))
            }
            spec::WindowFrameBoundary::Value(expr) => {
                let (value, _) = self.resolve_window_boundary(*expr, schema, state).await?;
                let ScalarValue::Int64(Some(value)) = value.cast_to(&DataType::Int64)? else {
                    return Err(PlanError::invalid("invalid window boundary offset"));
                };
                match value {
                    i64::MIN => Ok(WindowFrameBound::Preceding(ScalarValue::UInt64(None))),
                    i64::MAX => Ok(WindowFrameBound::Following(ScalarValue::UInt64(None))),
                    0 => Ok(WindowFrameBound::CurrentRow),
                    x if x < 0 => Ok(WindowFrameBound::Preceding(ScalarValue::UInt64(Some(
                        -x as u64,
                    )))),
                    x => Ok(WindowFrameBound::Following(ScalarValue::UInt64(Some(
                        x as u64,
                    )))),
                }
            }
        }
    }

    async fn resolve_window_boundary_value(
        &self,
        value: spec::WindowFrameBoundary,
        order_by: &[expr::Sort],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<WindowFrameBound> {
        // Helper to get the data type from the order_by expression for casting
        let get_order_by_type = || -> PlanResult<DataType> {
            let [order_by] = order_by else {
                return Err(PlanError::invalid(
                    "range window frame requires exactly one order by expression",
                ));
            };
            Ok(order_by.expr.to_field(schema)?.1.data_type().clone())
        };

        match value {
            spec::WindowFrameBoundary::CurrentRow => Ok(WindowFrameBound::CurrentRow),
            spec::WindowFrameBoundary::UnboundedPreceding => {
                Ok(WindowFrameBound::Preceding(ScalarValue::Null))
            }
            spec::WindowFrameBoundary::UnboundedFollowing => {
                Ok(WindowFrameBound::Following(ScalarValue::Null))
            }
            spec::WindowFrameBoundary::Preceding(expr) => {
                let (value, interval) = self.resolve_window_boundary(*expr, schema, state).await?;
                // Cast numeric boundaries to match the ORDER BY type.
                // Non-numeric boundaries (e.g. INTERVAL for TIMESTAMP ORDER BY) are left as-is
                // since DataFusion handles interval arithmetic directly, except an offset
                // over a DATE (see `date_frame_offset`).
                let data_type = get_order_by_type()?;
                let value = if data_type.is_numeric() {
                    value.cast_to(&data_type)?
                } else {
                    date_frame_offset(value, interval, &data_type)?
                };
                Ok(WindowFrameBound::Preceding(value))
            }
            spec::WindowFrameBoundary::Following(expr) => {
                let (value, interval) = self.resolve_window_boundary(*expr, schema, state).await?;
                let data_type = get_order_by_type()?;
                let value = if data_type.is_numeric() {
                    value.cast_to(&data_type)?
                } else {
                    date_frame_offset(value, interval, &data_type)?
                };
                Ok(WindowFrameBound::Following(value))
            }
            spec::WindowFrameBoundary::Value(expr) => {
                let (value, _) = self.resolve_window_boundary(*expr, schema, state).await?;
                if value.is_null() {
                    Err(PlanError::invalid("window boundary value cannot be null"))
                } else {
                    let data_type = get_order_by_type()?;
                    let value = if data_type.is_numeric() {
                        value.cast_to(&data_type)?
                    } else {
                        value
                    };
                    let zero = ScalarValue::new_zero(&data_type)?;
                    match value.partial_cmp(&zero) {
                        None => Err(PlanError::invalid(
                            "cannot compare window boundary value with zero",
                        )),
                        Some(Ordering::Less) => {
                            let value = value.arithmetic_negate()?;
                            Ok(WindowFrameBound::Preceding(value))
                        }
                        Some(Ordering::Greater) => Ok(WindowFrameBound::Following(value)),
                        Some(Ordering::Equal) => Ok(WindowFrameBound::CurrentRow),
                    }
                }
            }
        }
    }
}

fn validate_window_filter_expr(
    filter_expr: expr::Expr,
    schema: &DFSchemaRef,
) -> PlanResult<expr::Expr> {
    if filter_expr.is_volatile() {
        return Err(PlanError::analysis(
            "[INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC] FILTER expression must be deterministic.",
        ));
    }
    if filter_expr.exists(|e| Ok(matches!(e, expr::Expr::AggregateFunction(_))))? {
        return Err(PlanError::analysis(
            "[INVALID_AGGREGATE_FILTER.CONTAINS_AGGREGATE] FILTER expression cannot contain an aggregate function.",
        ));
    }
    if filter_expr.exists(|e| Ok(matches!(e, expr::Expr::WindowFunction(_))))? {
        return Err(PlanError::analysis(
            "[INVALID_AGGREGATE_FILTER.CONTAINS_WINDOW_FUNCTION] FILTER expression cannot contain a window function.",
        ));
    }
    let filter_dt = filter_expr.get_type(schema)?;
    match unwrap_dictionary_and_ree(&filter_dt) {
        DataType::Boolean => Ok(filter_expr),
        DataType::Null => Ok(cast(filter_expr, DataType::Boolean)),
        _ => Err(PlanError::analysis(format!(
            "[INVALID_AGGREGATE_FILTER.NOT_BOOLEAN] FILTER expression must be of boolean type, got {filter_dt}."
        ))),
    }
}

/// Returns the offset of a RANGE frame ordered by a DATE as a calendar interval.
///
/// Day-time intervals are microsecond durations and integer offsets are plain numbers, and
/// DATE has no kernel for either: a frame bound that cannot be computed is taken as the
/// partition edge, so `RANGE BETWEEN INTERVAL 10 DAYS PRECEDING AND CURRENT ROW` (or
/// `RANGE BETWEEN 10 PRECEDING AND CURRENT ROW`) counted every earlier row.
/// DATE +/- a month-day-nano interval of whole days is supported.
///
/// As in Spark, a DATE takes an INT number of days or an `INTERVAL DAY`. Other integer types
/// and day-time intervals (`INTERVAL 24 HOURS`, `INTERVAL '1 0' DAY TO HOUR`) are refused with
/// `RANGE_FRAME_INVALID_TYPE`. When the interval metadata is unavailable, an offset of whole days
/// is accepted.
fn date_frame_offset(
    value: ScalarValue,
    interval: Option<spec::SparkIntervalMetadata>,
    order_by_type: &DataType,
) -> PlanResult<ScalarValue> {
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    match (order_by_type, value) {
        (DataType::Date32, ScalarValue::DurationMicrosecond(micros)) => {
            let day_field = match interval {
                Some(spec::SparkIntervalMetadata::DayTime {
                    start_field: spec::DayTimeIntervalField::Day,
                    end_field: spec::DayTimeIntervalField::Day,
                })
                | None => true,
                Some(_) => false,
            };
            if !day_field {
                return Err(date_range_frame_invalid_type());
            }
            match micros {
                Some(micros) => match i32::try_from(micros / MICROS_PER_DAY) {
                    Ok(days) if micros % MICROS_PER_DAY == 0 => Ok(days_interval(days)),
                    _ => Err(date_range_frame_invalid_type()),
                },
                None => Ok(ScalarValue::DurationMicrosecond(None)),
            }
        }
        (DataType::Date32, ScalarValue::Int32(Some(days))) => Ok(days_interval(days)),
        (DataType::Date32, ScalarValue::Int32(None)) => Ok(ScalarValue::Int32(None)),
        (DataType::Date32, value) if value.data_type().is_integer() => {
            Err(date_range_frame_invalid_type())
        }
        (_, value) => Ok(value),
    }
}

fn days_interval(days: i32) -> ScalarValue {
    ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, days, 0)))
}

fn date_range_frame_invalid_type() -> PlanError {
    PlanError::invalid(
        "[DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE] The data type \"DATE\" used in the order \
         specification does not match the data type of the range frame offset: a RANGE frame \
         over a DATE takes an INT or an INTERVAL DAY.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_date_frame_offset() -> PlanResult<()> {
        let ten_days = ScalarValue::DurationMicrosecond(Some(10 * 86_400_000_000));
        assert_eq!(
            date_frame_offset(ten_days.clone(), None, &DataType::Date32)?,
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, 10, 0)))
        );
        // Spark refuses an offset smaller than a day over a DATE.
        let thirty_six_hours = ScalarValue::DurationMicrosecond(Some(36 * 3_600_000_000));
        assert!(date_frame_offset(thirty_six_hours, None, &DataType::Date32).is_err());
        // A whole number of days written in hours is refused, as in Spark.
        let one_day = ScalarValue::DurationMicrosecond(Some(86_400_000_000));
        let hours = Some(spec::SparkIntervalMetadata::DayTime {
            start_field: spec::DayTimeIntervalField::Hour,
            end_field: spec::DayTimeIntervalField::Hour,
        });
        assert!(date_frame_offset(one_day.clone(), hours, &DataType::Date32).is_err());
        let day_to_hour = Some(spec::SparkIntervalMetadata::DayTime {
            start_field: spec::DayTimeIntervalField::Day,
            end_field: spec::DayTimeIntervalField::Hour,
        });
        assert!(date_frame_offset(one_day.clone(), day_to_hour, &DataType::Date32).is_err());
        let day = Some(spec::SparkIntervalMetadata::DayTime {
            start_field: spec::DayTimeIntervalField::Day,
            end_field: spec::DayTimeIntervalField::Day,
        });
        assert_eq!(
            date_frame_offset(one_day, day, &DataType::Date32)?,
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, 1, 0)))
        );
        // Typed NULL offsets of valid types are passed through, while invalid types are refused.
        assert_eq!(
            date_frame_offset(ScalarValue::Int32(None), None, &DataType::Date32)?,
            ScalarValue::Int32(None)
        );
        assert_eq!(
            date_frame_offset(
                ScalarValue::DurationMicrosecond(None),
                day,
                &DataType::Date32
            )?,
            ScalarValue::DurationMicrosecond(None)
        );
        assert!(
            date_frame_offset(
                ScalarValue::DurationMicrosecond(None),
                hours,
                &DataType::Date32
            )
            .is_err()
        );
        assert!(date_frame_offset(ScalarValue::Int64(None), None, &DataType::Date32).is_err());
        // An integer offset is a number of days.
        assert_eq!(
            date_frame_offset(ScalarValue::Int32(Some(4)), None, &DataType::Date32)?,
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, 4, 0)))
        );
        // Spark takes INT, not other integer types.
        let bigint = ScalarValue::Int64(Some(4));
        assert!(date_frame_offset(bigint, None, &DataType::Date32).is_err());
        // Other ORDER BY types keep the duration.
        let timestamp = DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None);
        assert_eq!(
            date_frame_offset(ten_days.clone(), None, &timestamp)?,
            ten_days
        );
        // The DATE bound computed from the offset.
        let offset = date_frame_offset(ten_days, None, &DataType::Date32)?;
        let bound = ScalarValue::Date32(Some(19_727)).sub_checked(offset)?;
        assert_eq!(bound, ScalarValue::Date32(Some(19_717)));
        Ok(())
    }
}
