// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::plan_err;
use datafusion_expr::Expr;
use sail_common::spec;
use sail_common_datafusion::metadata::{TYPE_METADATA_KEYS, cast_with_type_metadata};
use sail_common_datafusion::time_truncate::{TimeTruncate, truncate_time_expr_if_needed};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

pub(super) struct PythonUdf {
    pub python_version: String,
    pub eval_type: spec::PySparkUdfType,
    pub command: Vec<u8>,
    pub output_field: FieldRef,
}

pub(super) struct PythonUdtf {
    pub python_version: String,
    pub eval_type: spec::PySparkUdfType,
    pub command: Vec<u8>,
    /// The return type of the UDTF. When `None`, the UDTF uses an `analyze` static method
    /// to determine the return type dynamically.
    pub return_type: Option<DataType>,
}

impl PlanResolver<'_> {
    pub(super) fn resolve_python_udf(
        &self,
        function: spec::FunctionDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<PythonUdf> {
        let mut scope = state.enter_config_scope();
        let state = scope.state();
        state.config_mut().arrow_allow_large_var_types = true;

        let (output_type, eval_type, command, python_version) = match function {
            spec::FunctionDefinition::PythonUdf {
                output_type,
                eval_type,
                command,
                python_version,
                additional_includes: _,
            } => (output_type, eval_type, command, python_version),
            spec::FunctionDefinition::ScalarScalaUdf { .. } => {
                return Err(PlanError::todo("Scala UDF is not supported yet"));
            }
            spec::FunctionDefinition::JavaUdf { class_name, .. } => {
                return plan_err!("Can not load class {class_name}")?;
            }
        };
        let output_field = Arc::new(self.resolve_field(
            &spec::Field {
                name: String::new(),
                data_type: output_type,
                nullable: true,
                metadata: vec![],
            },
            state,
        )?);
        Ok(PythonUdf {
            python_version,
            eval_type,
            command,
            output_field,
        })
    }

    pub(super) fn finalize_python_udf_output_expr(expr: Expr, output_field: &Field) -> Expr {
        let expr = truncate_time_expr_if_needed(expr, None, output_field);
        if TYPE_METADATA_KEYS
            .iter()
            .any(|&key| output_field.metadata().contains_key(key))
            && !matches!(
                &expr,
                Expr::ScalarFunction(func) if func.func.inner().is::<TimeTruncate>()
            )
        {
            cast_with_type_metadata(expr, output_field)
        } else {
            expr
        }
    }

    pub(super) fn resolve_python_udtf(
        &self,
        function: spec::TableFunctionDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<PythonUdtf> {
        let mut scope = state.enter_config_scope();
        let state = scope.state();
        state.config_mut().arrow_allow_large_var_types = true;

        let (return_type, eval_type, command, python_version) = match function {
            spec::TableFunctionDefinition::PythonUdtf {
                return_type,
                eval_type,
                command,
                python_version,
            } => (return_type, eval_type, command, python_version),
        };
        let return_type = return_type
            .map(|rt| self.resolve_data_type(&rt, state))
            .transpose()?;
        Ok(PythonUdtf {
            python_version,
            eval_type,
            command,
            return_type,
        })
    }
}
