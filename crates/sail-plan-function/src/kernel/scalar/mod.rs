// SPDX-License-Identifier: Apache-2.0

//! Direct DataFusion `PhysicalExpr` + Arrow `FieldRef` constructors for built-in scalar and
//! generator kernels. No intermediate expression AST or secondary evaluation IR is built.

mod bound;
mod call;
mod cast;
mod env;
mod ops;
mod types;
pub(crate) mod udf_fn;

pub(crate) use crate::kernel::scalar::bound::{BoundExpr, BoundExprValue};
pub(crate) use crate::kernel::scalar::call::{call_higher_order, call_udf, lambda, lambda_var};
pub(crate) use crate::kernel::scalar::cast::{
    cast, coerce_bound_value_expr, private_cast, try_cast,
};
pub(crate) use crate::kernel::scalar::env::{
    KernelEnv, SemanticCoercionRecorder, verify_no_uncoerced_semantic_arguments,
};
pub(crate) use crate::kernel::scalar::ops::{
    binary, case_expr, in_list, is_null, like, lit, not, or, when,
};
pub(crate) use crate::kernel::scalar::types::{
    coerce_aggregate_udf_fields, coerce_window_udf_fields, common_branch_type,
};
