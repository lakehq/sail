// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::MemTable;
use datafusion::execution::SessionState;
use datafusion::optimizer::{AnalyzerRule, OptimizerRule};
use datafusion_common::metadata::{FieldMetadata, ScalarAndMetadata};
use datafusion_common::{DFSchema, DFSchemaRef, ParamValues, ScalarValue};
use datafusion_expr::{
    ColumnarValue, EmptyRelation, Expr, Extension, LogicalPlan, Projection, UNNAMED_TABLE,
};
use log::warn;
use sail_common::spec;
use sail_common_datafusion::array::record_batch::{
    cast_record_batch_positionally, normalize_local_relation_schema, read_record_batches,
};
use sail_common_datafusion::time_truncate::field_needs_time_truncation;
use sail_logical_optimizer::SimplifyExpressions;
use sail_logical_optimizer::type_coercion::TypeCoercion;
use sail_logical_plan::range::RangeNode;
use sail_logical_plan::repartition::{ExplicitRepartitionKind, ExplicitRepartitionNode};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Resolves a query plan that produces an empty relation.
    /// When `produce_one_row` is true, it can be used for literal projection with no input.
    pub(super) fn resolve_query_empty(&self, produce_one_row: bool) -> PlanResult<LogicalPlan> {
        Ok(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row,
            schema: DFSchemaRef::new(DFSchema::empty()),
        }))
    }

    pub(super) async fn resolve_query_range(
        &self,
        range: spec::Range,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Range {
            start,
            end,
            step,
            num_partitions,
        } = range;
        let start = start.unwrap_or(0);
        // TODO: use parallelism in Spark configuration as the default
        let num_partitions = num_partitions.unwrap_or(1);
        if num_partitions < 1 {
            return Err(PlanError::invalid(format!(
                "invalid number of partitions: {num_partitions}"
            )));
        }
        let alias = state.register_field_name("id");
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(RangeNode::try_new(alias, start, end, step, num_partitions)?),
        }))
    }

    pub(super) async fn resolve_query_with_parameters(
        &self,
        input: spec::QueryPlan,
        positional: Vec<spec::Expr>,
        named: Vec<(String, spec::Expr)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let session = self.ctx.state();
        let schema = Arc::new(DFSchema::empty());
        // Evaluate named arguments eagerly so that IDENTIFIER(:col) expressions
        // inside the query body can substitute their placeholder values at plan-resolution
        // time (before `with_param_values` is applied to the resolved plan).
        let named_params = {
            let mut params = HashMap::new();
            for (name, arg) in named {
                let param = self
                    .evaluate_query_parameter(arg, &schema, &session, state)
                    .await?;
                params.insert(name, param);
            }
            params
        };
        // Evaluate positional arguments eagerly for the same reason.
        let positional_params = {
            let mut params = vec![];
            for arg in positional {
                let param = self
                    .evaluate_query_parameter(arg, &schema, &session, state)
                    .await?;
                params.push(param);
            }
            params
        };
        // Enter a scope that makes both named and positional parameter values
        // available for IDENTIFIER clause evaluation inside the query body.
        let mut scope =
            state.enter_param_values_scope(named_params.clone(), positional_params.clone());
        let state = scope.state();
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        // Binding the parameters rewrites the plan, including the first references.
        let input = Self::scan_shared_cte_references(input, state)?;
        let input = if !positional_params.is_empty() {
            input.with_param_values(ParamValues::List(positional_params))?
        } else {
            input
        };
        if !named_params.is_empty() {
            Ok(input.with_param_values(ParamValues::Map(named_params))?)
        } else {
            Ok(input)
        }
    }

    async fn evaluate_query_parameter(
        &self,
        arg: spec::Expr,
        schema: &DFSchemaRef,
        session: &SessionState,
        state: &mut PlanResolverState,
    ) -> PlanResult<ScalarAndMetadata> {
        let NamedExpr { expr, metadata, .. } =
            self.resolve_named_expression(arg, schema, state).await?;
        self.evaluate_constant_expression(expr, metadata, session)
    }

    /// Evaluates a constant expression through the active session's analyzer (`TypeCoercion`,
    /// `convert_string_to_time_casts`, `convert_session_timestamp_casts`) and expression
    /// simplifier (`SimplifyExpressions`), falling back to physical evaluation on a 1-row empty
    /// batch under the active `SessionState`.
    pub(super) fn evaluate_constant_expression(
        &self,
        expr: Expr,
        metadata: Vec<(String, String)>,
        session: &SessionState,
    ) -> PlanResult<ScalarAndMetadata> {
        let empty = Arc::new(self.resolve_query_empty(true)?);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        let plan = plan.resolve_lambda_variables()?.data;
        let plan = TypeCoercion::new().analyze(plan, session.config_options())?;
        let mut merged = plan
            .schema()
            .fields()
            .first()
            .map(|f| f.metadata().clone())
            .unwrap_or_default();
        for (k, v) in metadata {
            merged.insert(k, v);
        }
        let type_meta =
            sail_common_datafusion::metadata::type_metadata(&FieldMetadata::from(merged));
        let opt_meta = (!type_meta.is_empty()).then_some(type_meta);

        let plan = SimplifyExpressions::default()
            .rewrite(plan, session)
            .map_err(|e| PlanError::invalid(e.to_string()))?
            .data;
        let plan = plan.resolve_lambda_variables()?.data;
        let LogicalPlan::Projection(projection) = plan else {
            return Err(PlanError::internal(
                "expected projection when evaluating constant expression",
            ));
        };
        let mut simplified = projection
            .expr
            .into_iter()
            .next()
            .ok_or_else(|| PlanError::internal("missing constant expression in projection"))?;
        while let Expr::Alias(alias) = simplified {
            simplified = *alias.expr;
        }
        if let Expr::Literal(value, literal_meta) = simplified {
            let final_meta = opt_meta.or_else(|| {
                literal_meta
                    .map(|m| sail_common_datafusion::metadata::type_metadata(&m))
                    .filter(|m| !m.is_empty())
            });
            return Ok(ScalarAndMetadata::new(value, final_meta));
        }

        let empty_schema = DFSchema::empty();
        let physical_expr = session
            .create_physical_expr(simplified, &empty_schema)
            .map_err(|e| PlanError::invalid(e.to_string()))?;
        let input = RecordBatch::try_new_with_options(
            Arc::clone(empty_schema.inner()),
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(1)),
        )?;
        let value = match physical_expr
            .evaluate(&input)
            .map_err(|e| PlanError::invalid(e.to_string()))?
        {
            ColumnarValue::Array(array) => {
                if array.len() != 1 {
                    return Err(PlanError::invalid(format!(
                        "expected a single value, but got {}",
                        array.len()
                    )));
                }
                ScalarValue::try_from_array(array.as_ref(), 0)
                    .map_err(|e| PlanError::invalid(e.to_string()))?
            }
            ColumnarValue::Scalar(scalar) => scalar,
        };
        Ok(ScalarAndMetadata::new(value, opt_meta))
    }

    pub(super) async fn resolve_query_local_relation(
        &self,
        data: Option<Vec<u8>>,
        schema: Option<spec::Schema>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let batches = if let Some(data) = data {
            read_record_batches(&data)?
        } else {
            vec![]
        };
        let (schema, batches) = if let Some(schema) = schema {
            let schema = Arc::new(self.resolve_schema(schema, state)?);
            let batches = batches
                .into_iter()
                .map(|b| Ok(cast_record_batch_positionally(b, schema.clone())?))
                .collect::<PlanResult<_>>()?;
            (schema, batches)
        } else if let [batch, ..] = batches.as_slice() {
            let schema = Arc::new(normalize_local_relation_schema(batch.schema().as_ref()));
            let needs_cast = schema.as_ref() != batch.schema().as_ref()
                || schema
                    .fields()
                    .iter()
                    .any(|f| field_needs_time_truncation(None, f));
            let batches = if needs_cast {
                batches
                    .into_iter()
                    .map(|b| Ok(cast_record_batch_positionally(b, Arc::clone(&schema))?))
                    .collect::<PlanResult<_>>()?
            } else {
                batches
            };
            (schema, batches)
        } else {
            return Err(PlanError::invalid("missing schema for local relation"));
        };
        let table_provider = Arc::new(MemTable::try_new(schema, vec![batches])?);
        self.resolve_table_provider_with_rename(
            table_provider,
            UNNAMED_TABLE,
            None,
            vec![],
            None,
            state,
        )
    }

    pub(super) async fn resolve_query_hint(
        &self,
        input: spec::QueryPlan,
        name: String,
        parameters: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;

        let is_range = name.eq_ignore_ascii_case("REPARTITION_BY_RANGE");
        if is_range || name.eq_ignore_ascii_case("REPARTITION") {
            let mut parameters = parameters.into_iter().peekable();
            let num_partitions = if parameters.peek().is_some_and(is_partition_count_literal) {
                let parameter = parameters
                    .next()
                    .ok_or_else(|| PlanError::internal("missing hint parameter"))?;
                Some(
                    self.resolve_hint_partition_count(&name, &[parameter], input.schema(), state)
                        .await?,
                )
            } else {
                None
            };
            let columns = parameters
                .map(|parameter| match parameter {
                    spec::Expr::UnresolvedAttribute { .. } => Ok(parameter),
                    spec::Expr::Literal(spec::Literal::Utf8 { value: Some(name) }) => {
                        let name = sail_sql_analyzer::expression::from_ast_object_name(
                            sail_sql_analyzer::parser::parse_object_name(&name)
                                .map_err(|e| PlanError::analysis(e.to_string()))?,
                        )?;
                        Ok(spec::Expr::UnresolvedAttribute {
                            name,
                            plan_id: None,
                            is_metadata_column: false,
                        })
                    }
                    _ => Err(PlanError::analysis(format!(
                        "{} hint parameters must be column names after the optional partition count",
                        name.to_ascii_uppercase()
                    ))),
                })
                .collect::<PlanResult<Vec<_>>>()?;
            // The range hint sorts each column ascending, like Spark.
            let columns = if is_range {
                columns
                    .into_iter()
                    .map(|column| {
                        spec::Expr::SortOrder(spec::SortOrder {
                            child: Box::new(column),
                            direction: spec::SortDirection::Ascending,
                            null_ordering: spec::NullOrdering::Unspecified,
                        })
                    })
                    .collect()
            } else {
                columns
            };
            let num_partitions = Some(num_partitions.unwrap_or(self.config.shuffle_partitions));
            if !columns.is_empty() {
                return self
                    .resolve_repartition_by_expression(input, columns, num_partitions, state)
                    .await;
            }
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(ExplicitRepartitionNode::new(
                    Arc::new(input),
                    num_partitions,
                    ExplicitRepartitionKind::RoundRobin,
                )),
            }));
        }

        let repartition_kind = if name.eq_ignore_ascii_case("COALESCE") {
            Some(ExplicitRepartitionKind::Coalesce)
        } else {
            None
        };

        if let Some(repartition_kind) = repartition_kind {
            let num_partitions = self
                .resolve_hint_partition_count(&name, &parameters, input.schema(), state)
                .await?;
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(ExplicitRepartitionNode::new(
                    Arc::new(input),
                    Some(num_partitions),
                    repartition_kind,
                )),
            }));
        }

        warn!("Hint operation is not yet supported and is a no-op");
        Ok(input)
    }

    async fn resolve_hint_partition_count(
        &self,
        hint_name: &str,
        parameters: &[spec::Expr],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<usize> {
        let hint_name = hint_name.to_uppercase();
        let [parameter] = parameters else {
            return Err(PlanError::analysis(format!(
                "{hint_name} hint requires exactly one partition count"
            )));
        };

        let expr = self
            .resolve_expression(parameter.clone(), schema, state)
            .await?;
        let value = literal_partition_count(&hint_name, &expr)?;
        if value < 1 {
            return Err(PlanError::invalid(format!(
                "{hint_name} hint requires at least one partition"
            )));
        }
        Ok(value)
    }

    pub(super) async fn resolve_query_collect_metrics(
        &self,
        _input: spec::QueryPlan,
        _name: String,
        _metrics: Vec<spec::Expr>,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(PlanError::todo("collect metrics"))
    }

    pub(super) async fn resolve_query_parse(
        &self,
        _parse: spec::Parse,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(PlanError::todo("parse"))
    }

    pub(super) async fn resolve_query_with_watermark(
        &self,
        _watermark: spec::WithWatermark,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(PlanError::todo("with watermark"))
    }
}

fn is_partition_count_literal(expr: &spec::Expr) -> bool {
    // SQL signs are represented as unary functions before expression resolution.
    let expr = if let spec::Expr::UnresolvedFunction(function) = expr
        && matches!(function.function_name.parts(), [name] if matches!(name.as_ref(), "+" | "-"))
        && let [argument] = function.arguments.as_slice()
    {
        argument
    } else {
        expr
    };
    // Sail also recognizes Int64 counts; Spark only recognizes Int8/Int16/Int32.
    matches!(
        expr,
        spec::Expr::Literal(
            spec::Literal::Int8 { .. }
                | spec::Literal::Int16 { .. }
                | spec::Literal::Int32 { .. }
                | spec::Literal::Int64 { .. }
        )
    )
}

// Int64 hint counts are a Sail extension: plans use usize and worker messages use u64.
// Accepting the type does not guarantee that an arbitrarily large count is executable.
fn literal_partition_count(hint_name: &str, expr: &Expr) -> PlanResult<usize> {
    match expr {
        Expr::Literal(ScalarValue::Int8(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int16(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int32(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int64(Some(value)), _metadata) => usize::try_from(*value)
            .map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint partition count is out of range"))
            }),
        _ => Err(PlanError::analysis(format!(
            "{hint_name} hint partition count must be an integer"
        ))),
    }
}
