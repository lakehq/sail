// SPDX-License-Identifier: Apache-2.0

use datafusion::logical_expr::LogicalPlan;
use sail_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

#[derive(Debug)]
pub struct NamedPlan {
    pub plan: LogicalPlan,
    /// The user-facing fields for query plan,
    /// or `None` for a non-query plan (e.g. a DDL statement).
    pub fields: Option<Vec<String>>,
}

impl PlanResolver<'_> {
    /// Resolves a plan into a named plan.
    pub async fn resolve_named_plan(&self, plan: spec::Plan) -> PlanResult<NamedPlan> {
        let ctx = self.config.statement_context(self.ctx);
        let resolver = PlanResolver {
            ctx: &ctx,
            config: self.config.clone(),
            share_ctes: self.share_ctes,
        };
        let mut state = PlanResolverState::new();
        match plan {
            spec::Plan::Query(query) => {
                let plan = resolver.resolve_query_plan(query, &mut state).await?;
                let plan = Self::scan_shared_cte_definitions(plan, &state, true)?;
                let plan = Self::preserve_order_sensitive_aggregate_sorts(plan)?;
                let fields = Some(Self::get_field_names(plan.schema(), &state)?);
                Ok(NamedPlan { plan, fields })
            }
            spec::Plan::Command(command) => {
                let plan = resolver.resolve_command_plan(command, &mut state).await?;
                let plan = Self::scan_shared_cte_definitions(plan, &state, true)?;
                let plan = Self::preserve_order_sensitive_aggregate_sorts(plan)?;
                Ok(NamedPlan { plan, fields: None })
            }
        }
    }
}
