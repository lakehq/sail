// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use chrono::FixedOffset;
use datafusion::arrow::array::timezone::Tz;
use lazy_static::lazy_static;

use crate::catalog::common::ScalarFunction;
use crate::catalog::error::{PlanError, PlanResult};

mod aggregate;
pub(crate) mod common;
pub(crate) mod config;
pub(crate) mod datetime_utils;
pub(crate) mod error;
mod generator;
mod scalar;
mod window;

pub(crate) use aggregate::{
    get_built_in_aggregate_function, list_built_in_aggregate_function_names,
};
pub(crate) use window::{get_built_in_window_function, list_built_in_window_function_names};

lazy_static! {
    pub static ref BUILT_IN_SCALAR_FUNCTIONS: HashMap<&'static str, ScalarFunction> =
        HashMap::from_iter(scalar::list_built_in_scalar_functions());
    pub static ref BUILT_IN_GENERATOR_FUNCTIONS: HashMap<&'static str, ScalarFunction> =
        HashMap::from_iter(generator::list_built_in_generator_functions());
}

pub fn is_built_in_generator_function(name: &str) -> bool {
    BUILT_IN_GENERATOR_FUNCTIONS.contains_key(name)
}

pub fn parse_timezone(tz: &str) -> PlanResult<Tz> {
    tz.parse::<Tz>()
        .or_else(|_| {
            tz.parse::<FixedOffset>()
                .map(|offset| offset.to_string().parse::<Tz>())
                .unwrap_or_else(|e| Err(arrow::error::ArrowError::ParseError(e.to_string())))
        })
        .map_err(|e| PlanError::invalid(format!("invalid timezone '{tz}': {e}")))
}

pub fn is_spark_compatible_arrow_fixed_offset(timezone: &str) -> bool {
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
