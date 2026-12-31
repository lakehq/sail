// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::functions_aggregate::grouping;
use datafusion_common::ScalarValue;
use datafusion_expr::{AggregateUDF, ScalarUDF};
use sail_common::metadata::SAIL_LIST_FIELD_NAME;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::aggregate::array_agg::ArrayAgg;
use sail_function::aggregate::first_last::{FirstValue, LastValue};
use sail_function::aggregate::grouping_id::GroupingId;
use sail_function::aggregate::max_min_by::{MaxBy, MinBy};
use sail_function::aggregate::mode::Mode;
use sail_function::aggregate::schema_of_variant_agg::SchemaOfVariantAgg;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;

use crate::builtin::common::{
    AggFunctionInput, coalesce_to_empty_array, extract_arguments_and_ignore_nulls,
    normalize_distinct_floats,
};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{AggregatePlan, builtin, call_udf, cast, lit, when};

pub(super) fn grouping_fn(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        has_filter,
        order_by_arguments,
        function_context: _,
    } = input;
    if distinct || ignore_nulls.is_some() || has_filter || !order_by_arguments.is_empty() {
        return Err(PlanFunctionError::invalid(
            "invalid grouping function clause",
        ));
    }
    let mut plan = AggregatePlan::udf(grouping::grouping_udaf(), arguments, false, false)?;
    plan.return_field = Arc::new(Field::new("grouping", DataType::Int8, false));
    Ok(plan)
}

pub(super) fn grouping_id(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        has_filter,
        order_by_arguments,
        function_context: _,
    } = input;
    if distinct || ignore_nulls.is_some() || has_filter || !order_by_arguments.is_empty() {
        return Err(PlanFunctionError::invalid(
            "invalid grouping_id function clause",
        ));
    }
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(GroupingId::new())),
        arguments,
        false,
        false,
    )
}

pub(super) fn first_value(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let (args, ignore_nulls) =
        extract_arguments_and_ignore_nulls(input.arguments, input.ignore_nulls)?;
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(FirstValue::new())),
        args,
        false,
        ignore_nulls,
    )
}

pub(super) fn last_value(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let (args, ignore_nulls) =
        extract_arguments_and_ignore_nulls(input.arguments, input.ignore_nulls)?;
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(LastValue::new())),
        args,
        false,
        ignore_nulls,
    )
}

pub(super) fn max_by(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(MaxBy::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn min_by(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(MinBy::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn mode(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(Mode::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn schema_of_variant_agg(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    AggregatePlan::udf(
        Arc::new(AggregateUDF::from(SchemaOfVariantAgg::new())),
        input.arguments,
        input.distinct,
        input.ignore_nulls.unwrap_or(false),
    )
}

pub(super) fn collect_set(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let ignore_nulls = input.ignore_nulls.unwrap_or(true);
    let arg = input.arguments.one()?;
    let element_field = arg.field_ref()?;
    let arg = if input.order_by_arguments.is_empty() {
        normalize_distinct_floats(arg, element_field.data_type())
    } else {
        arg
    };

    let (extra_filter, agg_ignore_nulls) = if ignore_nulls {
        (Some(arg.clone().is_not_null()), false)
    } else {
        (None, false)
    };

    let plan = AggregatePlan::udf_with_filter(
        Arc::new(AggregateUDF::from(ArrayAgg::default())),
        vec![arg],
        true,
        agg_ignore_nulls,
        extra_filter,
    )?;
    plan.with_post(|slot| coalesce_to_empty_array(slot, element_field.as_ref()))
}

pub(super) fn array_agg_compacted(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let ignore_nulls = input.ignore_nulls.unwrap_or(true);
    let arg = input.arguments.one()?;
    let element_field = arg.field_ref()?;
    let arg = if input.distinct && input.order_by_arguments.is_empty() {
        normalize_distinct_floats(arg, element_field.data_type())
    } else {
        arg
    };

    let (extra_filter, agg_ignore_nulls) = if input.distinct && ignore_nulls {
        (Some(arg.clone().is_not_null()), false)
    } else {
        (None, ignore_nulls)
    };

    let plan = AggregatePlan::udf_with_filter(
        Arc::new(AggregateUDF::from(ArrayAgg::default())),
        vec![arg],
        input.distinct,
        agg_ignore_nulls,
        extra_filter,
    )?;
    plan.with_post(|slot| coalesce_to_empty_array(slot, element_field.as_ref()))
}

pub(super) fn listagg(input: AggFunctionInput) -> PlanFunctionResult<AggregatePlan> {
    let (agg_col, other_args) = input.arguments.at_least_one()?;
    let agg_col_type = agg_col.data_type()?;
    if agg_col_type == DataType::Null {
        return AggregatePlan::constant(lit(ScalarValue::Null));
    }
    let delim = other_args.first().cloned().unwrap_or_else(|| lit(""));

    let plan = AggregatePlan::udf(
        Arc::new(AggregateUDF::from(ArrayAgg::default())),
        vec![agg_col],
        input.distinct,
        true,
    )?;

    let delim = cast(delim, DataType::Utf8);
    let delim = if delim.nullable()? {
        call_udf(ScalarUDF::from(CoalesceFunc::new()), vec![delim, lit("")])
    } else {
        delim
    };
    plan.with_post(|slot| {
        let string_agg = builtin::array_to_string(
            cast(
                slot,
                DataType::List(Arc::new(Field::new(
                    SAIL_LIST_FIELD_NAME,
                    DataType::Utf8,
                    true,
                ))),
            ),
            delim,
            None,
        );

        let casted_agg = match agg_col_type {
            DataType::Binary | DataType::BinaryView => cast(string_agg, DataType::Binary),
            DataType::LargeBinary => cast(string_agg, DataType::LargeBinary),
            _ => string_agg,
        };

        when(casted_agg.clone().is_not_null(), casted_agg)
            .when(lit(true), lit(ScalarValue::Null))
            .end()
    })
}
