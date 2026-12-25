// SPDX-License-Identifier: Apache-2.0

pub(super) mod lambda;
pub(crate) mod structured;
mod udf;

pub(super) use udf::make_scalar_function;
