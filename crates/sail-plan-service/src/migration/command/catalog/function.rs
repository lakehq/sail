// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    CatalogCommand, CommandKind, DescribeFunction, DropFunction, FunctionExists, GetFunction,
    ListFunctions, RefreshFunction, RegisterFunction, RegisterTableFunction, ShowFunctions,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::{
    SpecTranslator, convert_host_inline_udf, convert_host_table_udf,
};
use crate::operation::{HostFunctionRegistration, HostUdfKind};

impl SpecTranslator<'_> {
    pub(crate) fn translate_function_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::ShowFunctions {
                database,
                pattern,
                show_user_functions,
                show_system_functions,
            } => {
                let origin = self.origins.record("ShowFunctions", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern_optional_string(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ShowFunctions(ShowFunctions {
                        database,
                        pattern,
                        show_user_functions: *show_user_functions,
                        show_system_functions: *show_system_functions,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ListFunctions { database, pattern } => {
                let origin = self.origins.record("ListFunctions", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern_optional_string(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListFunctions(ListFunctions {
                        database,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::GetFunction { function } => {
                let origin = self.origins.record("GetFunction", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::GetFunction(GetFunction { function })),
                    origin,
                )
            }
            spec::CommandNode::FunctionExists { function } => {
                let origin = self.origins.record("FunctionExists", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::FunctionExists(FunctionExists {
                        function,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DescribeFunction { function, extended } => {
                let origin = self.origins.record("DescribeFunction", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DescribeFunction(DescribeFunction {
                        function,
                        extended: *extended,
                    })),
                    origin,
                )
            }
            spec::CommandNode::RegisterFunction(udf) => {
                let origin = self.origins.record("RegisterFunction", plan_id);
                let name = self.intern(udf.function_name.as_ref())?;
                let host_udf = convert_host_inline_udf(udf, self.graph.context())?;
                let output_type = match &host_udf.kind {
                    HostUdfKind::Python { output_type, .. } => {
                        Some(self.add_arrow_data_type(output_type)?)
                    }
                    HostUdfKind::Unsupported { .. } => None,
                };
                let handle = self
                    .catalog_state
                    .register_function_registration(HostFunctionRegistration::Scalar(host_udf))?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::RegisterFunction(RegisterFunction {
                        name,
                        deterministic: udf.deterministic,
                        output_type,
                        registration_handle: handle.0,
                    })),
                    origin,
                )
            }
            spec::CommandNode::RegisterTableFunction(udtf) => {
                let origin = self.origins.record("RegisterTableFunction", plan_id);
                let name = self.intern(udtf.function_name.as_ref())?;
                let host_udtf =
                    convert_host_table_udf(udtf, self.graph.context().clone(), self.catalog_state)?;
                let output_type = host_udtf
                    .return_type
                    .as_ref()
                    .map(|dt| self.add_arrow_data_type(dt))
                    .transpose()?;
                let handle = self
                    .catalog_state
                    .register_function_registration(HostFunctionRegistration::Table(host_udtf))?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::RegisterTableFunction(
                        RegisterTableFunction {
                            name,
                            deterministic: udtf.deterministic,
                            output_type,
                            registration_handle: handle.0,
                        },
                    )),
                    origin,
                )
            }
            spec::CommandNode::RefreshFunction { function } => {
                let origin = self.origins.record("RefreshFunction", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::RefreshFunction(RefreshFunction {
                        function,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DropFunction {
                function,
                if_exists,
                is_temporary,
            } => {
                let origin = self.origins.record("DropFunction", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropFunction(DropFunction {
                        function,
                        if_exists: *if_exists,
                        is_temporary: *is_temporary,
                    })),
                    origin,
                )
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in function translation".to_string(),
            )),
        }
    }
}
