// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use chrono::FixedOffset;
use datafusion::arrow::array::timezone::Tz;
use lazy_static::lazy_static;

use crate::builtin::common::ScalarFunction;

mod aggregate;
pub(crate) mod common;
pub(crate) mod datetime_utils;
mod generator;
mod scalar;
mod window;

pub(crate) use aggregate::{
    list_built_in_aggregate_function_names, require_built_in_aggregate_function,
};
pub(crate) use window::{list_built_in_window_function_names, require_built_in_window_function};

lazy_static! {
    pub(crate) static ref BUILT_IN_SCALAR_FUNCTIONS: HashMap<&'static str, ScalarFunction> =
        HashMap::from_iter(scalar::list_built_in_scalar_functions());
    pub(crate) static ref BUILT_IN_GENERATOR_FUNCTIONS: HashMap<&'static str, ScalarFunction> =
        HashMap::from_iter(generator::list_built_in_generator_functions());
}

pub(crate) fn is_built_in_generator_function(name: &str) -> bool {
    BUILT_IN_GENERATOR_FUNCTIONS.contains_key(name)
}

pub(crate) fn is_spark_compatible_arrow_fixed_offset(timezone: &str) -> bool {
    if !timezone.starts_with('+') && !timezone.starts_with('-') {
        return false;
    }
    if timezone.parse::<Tz>().is_err() {
        return false;
    }
    let normalized = (timezone.len() == 3).then(|| format!("{timezone}:00"));
    normalized
        .as_deref()
        .unwrap_or(timezone)
        .parse::<FixedOffset>()
        .is_ok_and(|offset| offset.local_minus_utc().unsigned_abs() <= 18 * 60 * 60)
}
