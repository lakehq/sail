// SPDX-License-Identifier: Apache-2.0

mod bind;
mod constant;
mod discover;

pub use crate::services::function::bind::bind_function_request;
pub(crate) use crate::services::function::constant::{
    ConstantCastOptions, ConstantEvalOutcome, evaluate_constant_expression,
    evaluate_constant_expression_with_cast, expression_is_foldable_constant,
};
pub use crate::services::function::discover::discover_function_request;
