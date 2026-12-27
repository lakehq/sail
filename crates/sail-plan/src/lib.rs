// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::dataframe::DataFrame;
use datafusion::execution::SessionState;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::display::{PlanType, StringifiedPlan, ToStringifiedPlan};
use datafusion_expr::LogicalPlan;
use sail_common::spec;
use sail_common_datafusion::rename::physical_plan::rename_physical_plan;
use sail_common_datafusion::session::time_zone::{
    QueryStartTimestamp, session_time_zone, set_query_start, set_spark_session_time_zone,
};

use crate::config::PlanConfig;
use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::plan::NamedPlan;
use crate::shared_cte::{optimize_and_plan_shared_ctes, session_state_for_restart};
use crate::streaming::rewriter::{is_streaming_plan, rewrite_streaming_plan};

pub mod catalog;
pub mod config;
pub mod error;
pub mod explain;
pub mod formatter;
pub mod function;
pub mod procedure;
pub mod resolver;
pub mod scalar_subquery_key;
pub mod shared_cte;
mod streaming;

/// Executes a logical plan.
/// Catalog commands and barrier nodes are handled by the physical planner.
pub async fn execute_logical_plan(ctx: &SessionContext, plan: LogicalPlan) -> Result<DataFrame> {
    let df = ctx.execute_logical_plan(plan).await?;
    Ok(df)
}

/// Optimizes a resolved plan with its shared CTEs and creates the physical plan.
pub(crate) async fn plan_with_shared_ctes(
    session_state: &SessionState,
    plan: LogicalPlan,
) -> Result<(LogicalPlan, Arc<dyn ExecutionPlan>)> {
    let mut restart = false;
    optimize_and_plan_shared_ctes(
        plan,
        &mut |plan, query| {
            if query && std::mem::replace(&mut restart, true) {
                session_state_for_restart(session_state).optimize(&plan)
            } else {
                session_state.optimize(&plan)
            }
        },
        |plan| async {
            let plan = if is_streaming_plan(&plan)? {
                rewrite_streaming_plan(plan)?
            } else {
                plan
            };
            let physical = session_state
                .query_planner()
                .create_physical_plan(&plan, session_state)
                .await?;
            Ok((plan, physical))
        },
    )
    .await
}

/// Builds lightweight [`ConfigOptions`] for standalone resolution or constant evaluation
/// without cloning [`SessionState`]. Reuses `config.query_start` when already pinned.
pub fn build_query_config_options(
    ctx: &SessionContext,
    config: &PlanConfig,
) -> PlanResult<ConfigOptions> {
    let mut options: ConfigOptions = (**ctx.state_ref().read().config().options()).clone();
    if session_time_zone(&options) != Some(config.session_timezone.as_ref()) {
        set_spark_session_time_zone(&mut options, &config.session_timezone)?;
    }
    options.execution.enable_ansi_mode = config.ansi_mode;
    if let Some(start) = config.query_start {
        set_query_start(&mut options, start);
    }
    Ok(options)
}

/// Captures a single per-query [`SessionState`] snapshot pinned to one nanosecond
/// [`QueryStartTimestamp`], session time zone, and ANSI mode. Both
/// `ConfigOptions::extensions` (`QueryStartTimestamp`) and
/// `ExecutionProps::query_execution_start_time` are synchronized to the exact same instant.
pub fn build_query_session_state(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
) -> PlanResult<(Arc<SessionState>, Arc<PlanConfig>)> {
    let mut state = ctx.state();
    let start = config.query_start.unwrap_or_else(QueryStartTimestamp::now);
    {
        let options = state.config_mut().options_mut();
        if session_time_zone(options) != Some(config.session_timezone.as_ref()) {
            set_spark_session_time_zone(options, &config.session_timezone)?;
        }
        options.execution.enable_ansi_mode = config.ansi_mode;
        set_query_start(options, start);
    }
    state.execution_props_mut().query_execution_start_time = start.to_datetime_utc();
    let config = if config.query_start == Some(start) {
        config
    } else {
        Arc::new((*config).clone().with_query_start(start))
    };
    Ok((Arc::new(state), config))
}

pub async fn resolve_and_execute_plan_with_config(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
) -> PlanResult<(Arc<dyn ExecutionPlan>, Vec<StringifiedPlan>, SessionConfig)> {
    let mut info = vec![];
    let (session_state, config) = build_query_session_state(ctx, config)?;
    let resolver = PlanResolver::new(ctx, config)
        .with_session_state(Arc::clone(&session_state))
        .with_shared_ctes();
    let NamedPlan { plan, fields } = resolver.resolve_named_plan(plan).await?;
    info.push(plan.to_stringified(PlanType::InitialLogicalPlan));
    let (logical, plan, session_config) = match plan {
        LogicalPlan::Statement(_) | LogicalPlan::Ddl(_) => {
            let df = execute_logical_plan(ctx, plan).await?;
            let (stmt_state, plan) = df.into_parts();
            let (logical, physical) = plan_with_shared_ctes(&stmt_state, plan).await?;
            (logical, physical, stmt_state.config().clone())
        }
        plan => {
            let (logical, physical) = plan_with_shared_ctes(&session_state, plan).await?;
            (logical, physical, session_state.config().clone())
        }
    };
    info.push(logical.to_stringified(PlanType::FinalLogicalPlan));
    let plan = if let Some(fields) = fields {
        rename_physical_plan(plan, &fields)?
    } else {
        plan
    };
    info.push(StringifiedPlan::new(
        PlanType::FinalPhysicalPlan,
        displayable(plan.as_ref()).indent(true).to_string(),
    ));
    Ok((plan, info, session_config))
}

pub async fn resolve_and_execute_plan(
    ctx: &SessionContext,
    config: Arc<PlanConfig>,
    plan: spec::Plan,
) -> PlanResult<(Arc<dyn ExecutionPlan>, Vec<StringifiedPlan>)> {
    let (plan, info, _) = resolve_and_execute_plan_with_config(ctx, config, plan).await?;
    Ok((plan, info))
}
