// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::{LogicalPlan, ResetVariable, SetVariable};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_sql_analyzer::parser::parse_native_config_value;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;

const DATAFUSION_TIME_ZONE_KEY: &str = "datafusion.execution.time_zone";

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_set_variable(
        &self,
        variable: String,
        value: String,
    ) -> PlanResult<LogicalPlan> {
        let value = parse_native_config_value(&value).unwrap_or(value);
        let variable = normalize_variable_name(variable);
        if variable == DATAFUSION_TIME_ZONE_KEY {
            SparkTimeZone::parse(&value)?;
        }
        let statement = datafusion_expr::Statement::SetVariable(SetVariable { variable, value });

        Ok(LogicalPlan::Statement(statement))
    }

    pub(super) fn resolve_command_reset_variable(&self, variable: String) -> LogicalPlan {
        LogicalPlan::Statement(datafusion_expr::Statement::ResetVariable(ResetVariable {
            variable: normalize_variable_name(variable),
        }))
    }
}

// Only Flight SQL gets here with these names: Spark Connect stores them as plain Spark keys.
fn normalize_variable_name(variable: String) -> String {
    if variable.eq_ignore_ascii_case("timezone")
        || variable.eq_ignore_ascii_case("time.zone")
        || variable.eq_ignore_ascii_case(DATAFUSION_TIME_ZONE_KEY)
    {
        DATAFUSION_TIME_ZONE_KEY.to_string()
    } else {
        variable
    }
}
