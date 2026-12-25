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
mod metadata;
mod scalar;
mod window;

pub(crate) use aggregate::get_built_in_aggregate_function;
pub(crate) use window::get_built_in_window_function;

lazy_static! {
    pub static ref BUILT_IN_SCALAR_FUNCTIONS: HashMap<&'static str, ScalarFunction> =
        HashMap::from_iter(scalar::list_built_in_scalar_functions());
    pub static ref BUILT_IN_GENERATOR_FUNCTIONS: HashMap<&'static str, ScalarFunction> =
        HashMap::from_iter(generator::list_built_in_generator_functions());
}

const BUILT_IN_OPERATOR_FUNCTION_NAMES: &[&str] = &["<>", "between", "||"];

pub fn get_built_in_function(name: &str) -> PlanResult<ScalarFunction> {
    Ok(BUILT_IN_SCALAR_FUNCTIONS
        .get(name)
        .or_else(|| BUILT_IN_GENERATOR_FUNCTIONS.get(name))
        .ok_or_else(|| PlanError::unsupported(format!("unknown function: {name}")))?
        .clone())
}

pub fn is_built_in_generator_function(name: &str) -> bool {
    BUILT_IN_GENERATOR_FUNCTIONS.contains_key(name)
}

pub fn list_built_in_function_statuses() -> Vec<sail_common_datafusion::catalog::FunctionStatus> {
    let mut names: std::collections::HashSet<&str> = std::collections::HashSet::new();
    names.extend(BUILT_IN_SCALAR_FUNCTIONS.keys().copied());
    names.extend(BUILT_IN_GENERATOR_FUNCTIONS.keys().copied());
    names.extend(aggregate::list_built_in_aggregate_function_names());
    names.extend(window::list_built_in_window_function_names());
    names.extend(BUILT_IN_OPERATOR_FUNCTION_NAMES.iter().copied());
    names.insert("range");
    let mut statuses: Vec<_> = names
        .into_iter()
        .filter_map(metadata::built_in_public_function_status)
        .collect();
    statuses.sort_by(|a, b| a.name.cmp(&b.name));
    statuses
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
