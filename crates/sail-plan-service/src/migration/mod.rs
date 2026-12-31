// SPDX-License-Identifier: Apache-2.0

mod adapter;
mod command;
#[cfg(test)]
mod tests;
mod translate;

pub use crate::migration::adapter::{
    SpecSqlFrontend, analyze_schema, analyze_schema_with_operation, analyze_spec,
    analyze_spec_with_operation, build_physical_plan, build_physical_plan_with_operation,
    build_physical_plan_with_placement, build_physical_plan_with_placement_and_operation,
    collect_input_files, compile_spec, compile_spec_observed_with_operation,
    compile_spec_with_metrics, compile_spec_with_operation, execute_plan, explain_plan,
    explain_plan_with_metrics, explain_plan_with_operation,
    explain_plan_with_operation_and_metrics, new_spec_operation, resolve_data_type,
};
pub use crate::migration::translate::{
    translate_plan, translate_plan_for_operation, translate_query,
};
