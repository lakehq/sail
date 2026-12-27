// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/main/scala/org/apache/spark/sql/delta/DeltaTableValueFunctions.scala#L89-L183

use std::path::Path;
use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use chrono::{DateTime, SecondsFormat};
use datafusion::common::config::ConfigOptions;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{Expr, LogicalPlan, cast, lit};
use sail_common::spec;

use crate::error::{PlanError, PlanResult};
use crate::function::TABLE_CHANGES;
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_delta_cdf(
        &self,
        function: &str,
        arguments: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !(2..=3).contains(&arguments.len()) {
            return Err(PlanError::invalid(format!(
                "{function} requires 2 or 3 arguments: a table name or path, a starting boundary, and an optional ending boundary"
            )));
        }
        let schema = Arc::new(DFSchema::empty());
        let mut arguments = self.resolve_expressions(arguments, &schema, state).await?;
        let target = state.bind_query_parameters(arguments.remove(0))?;
        let target = match &target {
            Expr::Literal(value, _) => value.try_as_str().flatten(),
            _ => None,
        }
        .ok_or_else(|| {
            PlanError::invalid(format!(
                "{function} requires a string literal table name or path"
            ))
        })?;

        let config_options = self.query_config_options()?;
        let mut options = vec![("readChangeFeed".to_string(), "true".to_string())];
        for (prefix, argument) in ["starting", "ending"].into_iter().zip(arguments) {
            let expr = state.bind_query_parameters(argument)?;
            let expr = Self::simplify_standalone_expr_with_options(&config_options, &schema, expr)?;
            options.push(cdf_boundary_option(
                function,
                prefix,
                expr,
                &config_options,
                &schema,
            )?);
        }

        let path = if function == TABLE_CHANGES {
            let name = sail_sql_analyzer::expression::from_ast_object_name(
                sail_sql_analyzer::parser::parse_object_name(target)?,
            )?;
            match name.parts() {
                [format, path]
                    if format.as_ref().eq_ignore_ascii_case("delta")
                        && (Path::new(path.as_ref()).is_absolute()
                            || path.as_ref().contains(":/")) =>
                {
                    path.as_ref().to_owned()
                }
                _ => {
                    return self
                        .resolve_query_read_catalog_table(
                            spec::ReadNamedTable {
                                name,
                                temporal: None,
                                sample: None,
                                options,
                            },
                            Some("delta"),
                            state,
                        )
                        .await;
                }
            }
        } else {
            target.to_owned()
        };
        self.resolve_query_read_data_source_by_path(
            spec::ReadDataSource {
                format: Some("delta".to_owned()),
                paths: vec![path],
                schema: None,
                predicates: vec![],
                options,
            },
            state,
        )
        .await
    }
}

fn cdf_boundary_option(
    function: &str,
    prefix: &str,
    expr: Expr,
    config_options: &Arc<ConfigOptions>,
    schema: &DFSchema,
) -> PlanResult<(String, String)> {
    let Expr::Literal(value, _) = expr else {
        return Err(PlanError::invalid(format!(
            "{function} requires a constant {prefix} boundary"
        )));
    };
    if value.is_null() {
        return Err(PlanError::invalid(format!(
            "{function} {prefix} boundary cannot be NULL"
        )));
    }
    let micros = match &value {
        ScalarValue::Int32(_) | ScalarValue::Int64(_) => {
            return Ok((format!("{prefix}Version"), value.to_string()));
        }
        value if let Some(Some(text)) = value.try_as_str() => {
            let target = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
            let casted = PlanResolver::evaluate_constant_expr_with_options(
                config_options,
                schema,
                cast(lit(text.to_owned()), target),
            )?;
            match casted {
                ScalarValue::TimestampMicrosecond(Some(us), Some(_)) => us,
                _ => {
                    return Err(PlanError::invalid(format!(
                        "{function} {prefix} boundary '{text}' is not a valid timestamp"
                    )));
                }
            }
        }
        ScalarValue::TimestampSecond(Some(s), Some(_)) => s
            .checked_mul(1_000_000)
            .ok_or_else(|| PlanError::invalid("CDF boundary timestamp is out of range"))?,
        ScalarValue::TimestampMillisecond(Some(ms), Some(_)) => ms
            .checked_mul(1_000)
            .ok_or_else(|| PlanError::invalid("CDF boundary timestamp is out of range"))?,
        ScalarValue::TimestampMicrosecond(Some(us), Some(_)) => *us,
        ScalarValue::TimestampNanosecond(Some(ns), Some(_)) => ns.div_euclid(1_000),
        other => {
            return Err(PlanError::invalid(format!(
                "{function} {prefix} boundary must be INT, BIGINT, STRING or TIMESTAMP, got {}",
                other.data_type()
            )));
        }
    };
    let datetime = DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| PlanError::invalid("CDF boundary timestamp is out of range"))?;
    Ok((
        format!("{prefix}Timestamp"),
        datetime.to_rfc3339_opts(SecondsFormat::Micros, true),
    ))
}
