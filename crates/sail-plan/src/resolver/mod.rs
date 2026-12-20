// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::execution::{FunctionRegistry, SessionState};
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion::prelude::SessionContext;
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::{EmptyRelation, Expr, ExprSchemable, LogicalPlan, Projection};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::session::shared_cte::SharedCteConfig;
use sail_common_datafusion::session::time_zone::{
    session_time_zone, set_spark_session_time_zone_and_ansi_mode, spark_session_ansi_mode,
};

use crate::config::PlanConfig;
use crate::error::{PlanError, PlanResult};

mod command;
mod constraint;
mod data_type;
pub(crate) mod expression;
mod function;
mod lakehouse;
mod literal;
pub mod plan;
mod query;
mod schema;
mod state;
mod tree;

pub struct PlanResolver<'a> {
    ctx: &'a SessionContext,
    config: Arc<PlanConfig>,
    /// Whether the repeated references to a CTE are resolved as scans of the CTE.
    share_ctes: bool,
}

impl<'a> PlanResolver<'a> {
    pub fn new(ctx: &'a SessionContext, config: Arc<PlanConfig>) -> Self {
        Self {
            ctx,
            config,
            share_ctes: false,
        }
    }

    /// Resolves the repeated references to a CTE as scans of the CTE, if the session
    /// shares CTEs. The resolved plan must then be optimized and planned with
    /// [`optimize_and_plan_shared_ctes`](crate::shared_cte::optimize_and_plan_shared_ctes).
    pub fn with_shared_ctes(mut self) -> Self {
        self.share_ctes = self
            .ctx
            .extension::<SharedCteConfig>()
            .is_ok_and(|config| config.enabled());
        self
    }

    pub(crate) fn effective_config_options(&self) -> PlanResult<ConfigOptions> {
        let mut options: ConfigOptions = (**self.ctx.state().config().options()).clone();
        if session_time_zone(&options) != Some(self.config.session_timezone.as_ref())
            || spark_session_ansi_mode(&options) != Some(self.config.ansi_mode)
        {
            set_spark_session_time_zone_and_ansi_mode(
                &mut options,
                &self.config.session_timezone,
                self.config.ansi_mode,
            )?;
        }
        Ok(options)
    }

    pub(crate) fn effective_session_state(&self) -> PlanResult<SessionState> {
        let mut state = self.ctx.state();
        let needs_sync = {
            let options = state.config().options();
            session_time_zone(options) != Some(self.config.session_timezone.as_ref())
                || spark_session_ansi_mode(options) != Some(self.config.ansi_mode)
        };
        if needs_sync {
            set_spark_session_time_zone_and_ansi_mode(
                state.config_mut().options_mut(),
                &self.config.session_timezone,
                self.config.ansi_mode,
            )?;
            let options = state.config().options();
            let updated: Vec<_> = state
                .scalar_functions()
                .values()
                .filter_map(|udf| udf.inner().with_updated_config(options).map(Arc::new))
                .collect();
            for udf in updated {
                state.register_udf(udf)?;
            }
        }
        Ok(state)
    }

    /// Analyzes a standalone expression against `schema` using Sail's view/out-of-band
    /// analyzer rules (`ResolveLambdaVariables`, `NormalizeSubqueryAliases`,
    /// `ResolveGroupingFunction`, and session-aware `TypeCoercion` + timestamp rewrites).
    pub(crate) fn analyze_standalone_expr(
        &self,
        expr: Expr,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(schema),
        });
        let aliased = expr.alias("__sail_standalone_expr");
        let plan = LogicalPlan::Projection(Projection::try_new(vec![aliased], Arc::new(empty))?);
        let options = self.effective_config_options()?;
        let analyzed = sail_logical_optimizer::analyze_view_plan(plan, &options)?;
        let LogicalPlan::Projection(mut proj) = analyzed else {
            return Err(PlanError::internal(
                "expected Projection after standalone expression analysis",
            ));
        };
        let out = proj
            .expr
            .pop()
            .ok_or_else(|| PlanError::internal("missing analyzed standalone expression"))?;
        match out {
            Expr::Alias(alias) if alias.name == "__sail_standalone_expr" => Ok(*alias.expr),
            other => Ok(other),
        }
    }

    /// Analyzes a standalone command/DML predicate against `schema` using Sail's
    /// out-of-band analyzer rules, validating and coercing the predicate to `Boolean`.
    pub(crate) fn analyze_command_predicate(
        &self,
        expr: Expr,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let expr = self.analyze_standalone_expr(expr, schema)?;
        let data_type = expr.get_type(schema)?;
        if data_type == DataType::Boolean {
            return Ok(expr);
        }
        if matches!(
            unwrap_dictionary_and_ree(&data_type),
            DataType::Boolean | DataType::Null
        ) {
            return Ok(expr.cast_to(&DataType::Boolean, schema)?);
        }
        Err(PlanError::invalid(format!(
            "Condition must evaluate to boolean, got {data_type}"
        )))
    }

    /// Evaluates a constant expression under the current session's timezone, ANSI mode,
    /// and UDF registry (including session-timestamp cast rewriting and `ExprSimplifier`).
    pub(crate) fn evaluate_constant_expr(
        &self,
        expr: Expr,
        schema: &DFSchema,
    ) -> PlanResult<ScalarValue> {
        let session = self.effective_session_state()?;
        Ok(Self::evaluate_constant_expr_with_session(
            &session, schema, expr,
        )?)
    }

    /// Evaluates a constant expression against an explicit [`Session`].
    pub(crate) fn evaluate_constant_expr_with_session(
        session: &dyn Session,
        schema: &DFSchema,
        expr: Expr,
    ) -> datafusion_common::Result<ScalarValue> {
        if let Expr::Literal(scalar, _) = expr {
            return Ok(scalar);
        }
        let schema_ref = Arc::new(schema.clone());
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(&schema_ref),
        });
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.alias("__sail_standalone_expr")],
            Arc::new(empty),
        )?);
        let analyzed = sail_logical_optimizer::analyze_view_plan(plan, session.config_options())?;
        let LogicalPlan::Projection(mut proj) = analyzed else {
            return datafusion_common::internal_err!(
                "expected Projection after constant expression analysis"
            );
        };
        let out = proj.expr.pop().ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("missing analyzed constant expression")
        })?;
        let expr = match out {
            Expr::Alias(alias) if alias.name == "__sail_standalone_expr" => *alias.expr,
            other => other,
        };
        let context = SimplifyContext::builder()
            .with_schema(schema_ref)
            .with_config_options(Arc::new(session.config_options().clone()))
            .with_query_execution_start_time(session.execution_props().query_execution_start_time)
            .build();
        let simplified = ExprSimplifier::new(context)
            .with_max_cycles(10)
            .simplify(expr)?;
        LiteralEvaluator::from_session(session).evaluate(&simplified)
    }
}
