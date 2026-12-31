// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::{Expr, ScalarUDF, lit};
use sail_function::scalar::misc::raise_error::RaiseError;

/// Builds a direct DataFusion `raise_error(<message>)` expression without constructing a
/// temporary `PlanGraph`.
pub(crate) fn build_raise_error_expr(message: &str) -> Expr {
    ScalarUDF::from(RaiseError::new()).call(vec![lit(message)])
}
