// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, OnceLock};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::execution::SessionState;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::{EmptyRelation, Expr, ExprSchemable, LogicalPlan, Projection, Volatility};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::session::shared_cte::SharedCteConfig;
use sail_common_datafusion::session::time_zone::{QueryStartTimestamp, query_start};
use sail_python_udf::udf::expr_contains_python_udf;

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

pub(crate) fn spark_interval_metadata_for_expression(
    expression: &Expr,
    schema: &DFSchemaRef,
) -> datafusion_common::Result<Option<sail_common::spec::SparkIntervalMetadata>> {
    expression::spark_interval_metadata_for_expression(expression, schema)
}

pub struct PlanResolver<'a> {
    ctx: &'a SessionContext,
    config: Arc<PlanConfig>,
    session_state: OnceLock<Arc<SessionState>>,
    /// Whether the repeated references to a CTE are resolved as scans of the CTE.
    share_ctes: bool,
}

impl<'a> PlanResolver<'a> {
    pub fn new(ctx: &'a SessionContext, config: Arc<PlanConfig>) -> Self {
        Self {
            ctx,
            config,
            session_state: OnceLock::new(),
            share_ctes: false,
        }
    }

    /// Attaches a pre-built per-query [`SessionState`] snapshot so all planning,
    /// constant evaluation, EXPLAIN, and auxiliary sub-plan execution share one
    /// consistent timezone, ANSI mode, and nanosecond query-start timestamp.
    pub fn with_session_state(self, session_state: Arc<SessionState>) -> Self {
        let _ = self.session_state.set(session_state);
        self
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

    pub(crate) fn session_state(&self) -> PlanResult<&Arc<SessionState>> {
        if let Some(state) = self.session_state.get() {
            return Ok(state);
        }
        let (state, _) = crate::build_query_session_state(self.ctx, Arc::clone(&self.config))?;
        Ok(self.session_state.get_or_init(|| state))
    }

    pub(crate) fn query_config_options(&self) -> PlanResult<Arc<ConfigOptions>> {
        if let Some(state) = self.session_state.get() {
            return Ok(Arc::clone(state.config_options()));
        }
        Ok(Arc::new(crate::build_query_config_options(
            self.ctx,
            &self.config,
        )?))
    }

    pub(crate) fn analyze_standalone_expr_with_options(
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
        let options = self.query_config_options()?;
        Ok(Self::analyze_standalone_expr_with_options(
            expr,
            schema,
            options.as_ref(),
        )?)
    }

    /// Analyzes a standalone command/DML predicate against `schema` using Sail's
    /// out-of-band analyzer rules, validates and coerces the predicate to `Boolean`,
    /// simplifies it against the query's pinned configuration, lowers any remaining
    /// Spark casts (for non-subquery predicates), and syncs explicit cast fields.
    pub(crate) fn analyze_command_predicate(
        &self,
        expr: Expr,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let options = self.query_config_options()?;
        let expr = Self::analyze_standalone_expr_with_options(expr, schema, options.as_ref())?;
        let data_type = expr.get_type(schema)?;
        let expr = if data_type == DataType::Boolean {
            expr
        } else if matches!(
            unwrap_dictionary_and_ree(&data_type),
            DataType::Boolean | DataType::Null
        ) {
            expr.cast_to(&DataType::Boolean, schema)?
        } else {
            return Err(PlanError::invalid(format!(
                "Condition must evaluate to boolean, got {data_type}"
            )));
        };
        let has_subquery = expr.exists(|node| {
            Ok(matches!(
                node,
                Expr::InSubquery(_)
                    | Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::SetComparison(_)
            ))
        })?;
        let expr = Self::simplify_analyzed_expr_with_options(&options, schema, expr)?;
        if has_subquery {
            return Ok(expr);
        }
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(schema),
        });
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.alias("__sail_command_predicate")],
            Arc::new(empty),
        )?);
        let lowered = sail_logical_optimizer::LowerSparkCasts::lower_plan(plan, options.as_ref())?;
        let LogicalPlan::Projection(mut proj) = lowered else {
            return Err(PlanError::internal(
                "expected Projection after command predicate lowering",
            ));
        };
        let out = proj
            .expr
            .pop()
            .ok_or_else(|| PlanError::internal("missing lowered command predicate"))?;
        let out = match out {
            Expr::Alias(alias) if alias.name == "__sail_command_predicate" => *alias.expr,
            other => other,
        };
        Ok(sail_logical_optimizer::sync_explicit_cast_fields_in_expr(out, schema.as_ref())?.data)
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
        let options = self.query_config_options()?;
        Ok(Self::evaluate_constant_expr_with_options(
            &options, schema, expr,
        )?)
    }

    fn simplify_analyzed_expr_with_options(
        options: &Arc<ConfigOptions>,
        schema: &DFSchemaRef,
        expr: Expr,
    ) -> datafusion_common::Result<Expr> {
        if matches!(expr, Expr::Literal(_, _)) {
            return Ok(expr);
        }
        let query_start = query_start(options)
            .and_then(QueryStartTimestamp::to_datetime_utc)
            .or_else(|| Some(chrono::Utc::now()));
        let context = SimplifyContextBuilder::default()
            .with_schema(Arc::clone(schema))
            .with_config_options(Arc::clone(options))
            .with_query_execution_start_time(query_start)
            .build();
        let simplified = ExprSimplifier::new(context)
            .with_max_cycles(10)
            .simplify(expr)?;
        Ok(
            sail_logical_optimizer::sync_explicit_cast_fields_in_expr(simplified, schema.as_ref())?
                .data,
        )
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
        Self::simplify_analyzed_expr_with_options(options, &schema_ref, expr)
    }

    /// Evaluates an already-analyzed constant expression against an explicit [`ConfigOptions`].
    fn evaluate_analyzed_expr_with_options(
        options: &Arc<ConfigOptions>,
        schema: &DFSchemaRef,
        expr: Expr,
    ) -> datafusion_common::Result<ScalarValue> {
        let simplified = Self::simplify_analyzed_expr_with_options(options, schema, expr)?;
        if let Expr::Literal(scalar, _) = simplified {
            return Ok(scalar);
        }
        LiteralEvaluator::with_config_options(Arc::clone(options)).evaluate(&simplified)
    }

    /// Evaluates a constant expression against an explicit [`ConfigOptions`].
    pub(crate) fn evaluate_constant_expr_with_options(
        options: &Arc<ConfigOptions>,
        schema: &DFSchema,
        expr: Expr,
    ) -> datafusion_common::Result<ScalarValue> {
        if let Expr::Literal(scalar, _) = expr {
            return Ok(scalar);
        }
        let schema_ref = Arc::new(schema.clone());
        let analyzed = Self::analyze_standalone_expr_with_options(expr, &schema_ref, options)?;
        Self::evaluate_analyzed_expr_with_options(options, &schema_ref, analyzed)
    }

    /// Analyzes a constant-candidate expression FIRST (lowering Class B `Expr::Cast` /
    /// `Expr::TryCast` into `SparkCast` with exact `Volatility::Stable` / `Immutable`),
    /// checks volatility on the analyzed expression (`Immutable`, plus `Stable` when
    /// `allow_stable == true`), and only then simplifies and evaluates it.
    pub(crate) fn try_fold_constant_expr(
        expr: &Expr,
        schema: &DFSchema,
        options: &Arc<ConfigOptions>,
        allow_stable: bool,
    ) -> datafusion_common::Result<Option<ScalarValue>> {
        if let Expr::Literal(value, _) = expr {
            return Ok(Some(value.clone()));
        }
        if expr.exists(|node| {
            Ok(match node {
                Expr::ScalarFunction(f) => f.func.signature().volatility == Volatility::Volatile,
                Expr::HigherOrderFunction(f) => {
                    f.func.signature().volatility == Volatility::Volatile
                }
                Expr::Column(_)
                | Expr::OuterReferenceColumn(..)
                | Expr::ScalarVariable(..)
                | Expr::InSubquery(_)
                | Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::SetComparison(_)
                | Expr::Placeholder(_) => true,
                _ => false,
            })
        })? || expr_contains_python_udf(expr)?
        {
            return Ok(None);
        }
        let schema_ref = Arc::new(schema.clone());
        let Ok(analyzed) =
            Self::analyze_standalone_expr_with_options(expr.clone(), &schema_ref, options)
        else {
            return Ok(None);
        };
        let is_foldable = !analyzed.exists(|node| {
            Ok(match node {
                Expr::ScalarFunction(f) => match f.func.signature().volatility {
                    Volatility::Immutable => false,
                    Volatility::Stable => !allow_stable,
                    Volatility::Volatile => true,
                },
                Expr::HigherOrderFunction(f) => match f.func.signature().volatility {
                    Volatility::Immutable => false,
                    Volatility::Stable => !allow_stable,
                    Volatility::Volatile => true,
                },
                Expr::Column(_)
                | Expr::OuterReferenceColumn(..)
                | Expr::ScalarVariable(..)
                | Expr::InSubquery(_)
                | Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::SetComparison(_)
                | Expr::Placeholder(_) => true,
                _ => false,
            })
        })?;
        if !is_foldable {
            return Ok(None);
        }
        Ok(Self::evaluate_analyzed_expr_with_options(options, &schema_ref, analyzed).ok())
    }
}
