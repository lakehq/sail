// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::prelude::SessionContext;
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::{EmptyRelation, Expr, ExprSchemable, LogicalPlan, Projection};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::session::shared_cte::SharedCteConfig;
use sail_common_datafusion::session::time_zone::{
    query_start_utc_micros, session_time_zone, set_spark_session_time_zone,
};

use crate::config::PlanConfig;
use crate::error::{PlanError, PlanResult};

mod command;
mod constraint;
mod data_type;
mod expression;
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
        if session_time_zone(&options) != Some(self.config.session_timezone.as_ref()) {
            set_spark_session_time_zone(&mut options, &self.config.session_timezone)?;
        }
        options.execution.enable_ansi_mode = self.config.ansi_mode;
        Ok(options)
    }

    fn analyze_standalone_expr_with_options(
        expr: Expr,
        schema: &DFSchemaRef,
        options: &ConfigOptions,
    ) -> datafusion_common::Result<Expr> {
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(schema),
        });
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.alias("__sail_standalone_expr")],
            Arc::new(empty),
        )?);
        let analyzed = sail_logical_optimizer::analyze_view_plan(plan, options)?;
        let LogicalPlan::Projection(mut proj) = analyzed else {
            return datafusion_common::internal_err!(
                "expected Projection after standalone expression analysis"
            );
        };
        let out = proj.expr.pop().ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("missing analyzed standalone expression")
        })?;
        Ok(match out {
            Expr::Alias(alias) if alias.name == "__sail_standalone_expr" => *alias.expr,
            other => other,
        })
    }

    /// Analyzes a standalone expression against `schema` using Sail's view/out-of-band
    /// analyzer rules (`ResolveLambdaVariables`, `NormalizeSubqueryAliases`,
    /// `ResolveGroupingFunction`, and session-aware `TypeCoercion` + timestamp rewrites).
    pub(crate) fn analyze_standalone_expr(
        &self,
        expr: Expr,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let options = self.effective_config_options()?;
        Ok(Self::analyze_standalone_expr_with_options(
            expr, schema, &options,
        )?)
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

    /// Evaluates a constant expression under the current session's timezone and ANSI mode
    /// (including session-timestamp cast rewriting and `ExprSimplifier`).
    pub(crate) fn evaluate_constant_expr(
        &self,
        expr: Expr,
        schema: &DFSchema,
    ) -> PlanResult<ScalarValue> {
        if let Expr::Literal(scalar, _) = expr {
            return Ok(scalar);
        }
        let options = Arc::new(self.effective_config_options()?);
        Ok(Self::evaluate_constant_expr_with_options(
            &options, schema, expr,
        )?)
    }

    /// Analyzes and simplifies a standalone expression against an explicit [`ConfigOptions`],
    /// leaving non-constant expressions (such as subqueries or aggregates) un-evaluated.
    pub(crate) fn simplify_standalone_expr_with_options(
        options: &Arc<ConfigOptions>,
        schema: &DFSchema,
        expr: Expr,
    ) -> datafusion_common::Result<Expr> {
        if matches!(expr, Expr::Literal(_, _)) {
            return Ok(expr);
        }
        let schema_ref = Arc::new(schema.clone());
        let expr = Self::analyze_standalone_expr_with_options(expr, &schema_ref, options)?;
        if matches!(expr, Expr::Literal(_, _)) {
            return Ok(expr);
        }
        let query_start = query_start_utc_micros(options)
            .and_then(chrono::DateTime::from_timestamp_micros)
            .or_else(|| Some(chrono::Utc::now()));
        let context = SimplifyContextBuilder::default()
            .with_schema(schema_ref)
            .with_config_options(Arc::clone(options))
            .with_query_execution_start_time(query_start)
            .build();
        ExprSimplifier::new(context)
            .with_max_cycles(10)
            .simplify(expr)
    }

    /// Evaluates a constant expression against an explicit [`ConfigOptions`].
    pub(crate) fn evaluate_constant_expr_with_options(
        options: &Arc<ConfigOptions>,
        schema: &DFSchema,
        expr: Expr,
    ) -> datafusion_common::Result<ScalarValue> {
        let simplified = Self::simplify_standalone_expr_with_options(options, schema, expr)?;
        if let Expr::Literal(scalar, _) = simplified {
            return Ok(scalar);
        }
        LiteralEvaluator::with_config_options(Arc::clone(options)).evaluate(&simplified)
    }
}
