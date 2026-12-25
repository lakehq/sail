// SPDX-License-Identifier: Apache-2.0

use sail_function::scalar::jev::JevKind;

use crate::catalog::common::{ScalarFunction, ScalarFunctionBuilder as F};
use crate::expr::call_udf;

pub(super) fn list_built_in_jev_functions() -> Vec<(&'static str, ScalarFunction)> {
    JevKind::ALL
        .into_iter()
        .map(|kind| {
            (
                kind.name(),
                F::var_arg(move |args| {
                    Ok::<_, crate::catalog::error::PlanError>(call_udf(kind.udf(), args))
                }),
            )
        })
        .collect()
}
