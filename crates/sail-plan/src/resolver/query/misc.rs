// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch, new_empty_array};
use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::MemTable;
use datafusion_common::{DFSchema, DFSchemaRef, ParamValues, ScalarValue};
use datafusion_expr::{
    ColumnarValue, EmptyRelation, Expr, Extension, LogicalPlan, ScalarFunctionArgs, ScalarUDFImpl,
    UNNAMED_TABLE,
};
use log::warn;
use sail_common::spec;
use sail_common_datafusion::array::record_batch::{
    cast_record_batch_positionally, normalize_record_batch_timestamps_to_utc, read_record_batches,
};
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::datetime::lower_cast::contains_temporal_or_interval_type;
use sail_function::scalar::datetime::timestamp_cast::ContainerTemporalCast;
use sail_logical_plan::range::RangeNode;
use sail_logical_plan::repartition::{ExplicitRepartitionKind, ExplicitRepartitionNode};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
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
        let schema = Arc::new(DFSchema::empty());
        // Evaluate named arguments eagerly so that IDENTIFIER(:col) expressions
        // inside the query body can substitute their placeholder values at plan-resolution
        // time (before `with_param_values` is applied to the resolved plan).
        let named_params = {
            let mut params = HashMap::new();
            for (name, arg) in named {
                let expr = self.resolve_expression(arg, &schema, state).await?;
                let param = self
                    .evaluate_constant_expr(expr, &schema)
                    .map_err(|e| PlanError::invalid(e.to_string()))?;
                params.insert(name, param);
            }
            params
        };
        // Evaluate positional arguments eagerly for the same reason.
        let positional_params = {
            let mut params = vec![];
            for arg in positional {
                let expr = self.resolve_expression(arg, &schema, state).await?;
                let param = self
                    .evaluate_constant_expr(expr, &schema)
                    .map_err(|e| PlanError::invalid(e.to_string()))?;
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
            input.with_param_values(ParamValues::from(positional_params))?
        } else {
            input
        };
        if !named_params.is_empty() {
            Ok(input.with_param_values(ParamValues::from(named_params))?)
        } else {
            Ok(input)
        }
    }

    pub(super) async fn resolve_query_local_relation(
        &self,
        data: Option<Vec<u8>>,
        schema: Option<spec::Schema>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let batches = if let Some(data) = data {
            read_record_batches(&data)?
                .into_iter()
                .map(|b| Ok(normalize_record_batch_timestamps_to_utc(&b)?))
                .collect::<PlanResult<Vec<_>>>()?
        } else {
            vec![]
        };
        let (schema, batches) = if let Some(spec_schema) = schema {
            let spec_fields = spec_schema.fields.clone();
            let target_schema = Arc::new(self.resolve_schema(spec_schema, state)?);
            let batches = if batches.is_empty() {
                vec![]
            } else {
                let mut options_opt = None;
                batches
                    .into_iter()
                    .map(|batch| {
                        let source_schema = batch.schema();
                        let num_rows = batch.num_rows();
                        let mut cols = Vec::with_capacity(batch.num_columns());
                        let mut fields = Vec::with_capacity(batch.num_columns());
                        for (col_idx, (src_field, col_arr)) in source_schema
                            .fields()
                            .iter()
                            .zip(batch.columns())
                            .enumerate()
                        {
                            let dst_field = target_schema.fields().get(col_idx);
                            let spec_field = spec_fields.get(col_idx);
                            let needs_temporal_cast = match (dst_field, spec_field) {
                                (Some(dst), Some(sf)) => {
                                    src_field.data_type() != dst.data_type()
                                        && !is_variant_storage_field(src_field)
                                        && !is_variant_storage_field(dst)
                                        && !matches!(
                                            sf.data_type,
                                            spec::DataType::UserDefined { .. }
                                                | spec::DataType::Variant
                                                | spec::DataType::Geometry { .. }
                                                | spec::DataType::Geography { .. }
                                        )
                                        && (contains_temporal_or_interval_type(
                                            src_field.data_type(),
                                        ) || contains_temporal_or_interval_type(
                                            dst.data_type(),
                                        ))
                                }
                                _ => false,
                            };
                            if let (true, Some(dst)) = (needs_temporal_cast, dst_field) {
                                let converted = if num_rows == 0 {
                                    new_empty_array(dst.data_type())
                                } else {
                                    let options = match &options_opt {
                                        Some(opts) => opts,
                                        None => options_opt
                                            .insert(Arc::new(self.effective_config_options()?)),
                                    };
                                    let target_field =
                                        Arc::new(dst.as_ref().clone().with_nullable(
                                            src_field.is_nullable() || dst.is_nullable(),
                                        ));
                                    let udf = ContainerTemporalCast::new(
                                        Arc::clone(&target_field),
                                        Some(Arc::clone(&self.config.session_timezone)),
                                        self.config.ansi_mode,
                                        false,
                                        false,
                                    );
                                    udf.invoke_with_args(ScalarFunctionArgs {
                                        args: vec![ColumnarValue::Array(Arc::clone(col_arr))],
                                        arg_fields: vec![Arc::clone(src_field)],
                                        number_rows: num_rows,
                                        return_field: target_field,
                                        config_options: Arc::clone(options),
                                    })?
                                    .into_array(num_rows)?
                                };
                                fields.push(Arc::new(
                                    src_field
                                        .as_ref()
                                        .clone()
                                        .with_data_type(converted.data_type().clone())
                                        .with_nullable(
                                            src_field.is_nullable() || converted.null_count() > 0,
                                        ),
                                ));
                                cols.push(converted);
                            } else {
                                fields.push(Arc::clone(src_field));
                                cols.push(Arc::clone(col_arr));
                            }
                        }
                        let interim_schema = Arc::new(Schema::new_with_metadata(
                            fields,
                            source_schema.metadata().clone(),
                        ));
                        let interim = if cols.is_empty() {
                            RecordBatch::try_new_with_options(
                                interim_schema,
                                cols,
                                &datafusion::arrow::record_batch::RecordBatchOptions::new()
                                    .with_row_count(Some(num_rows)),
                            )?
                        } else {
                            RecordBatch::try_new(interim_schema, cols)?
                        };
                        Ok(cast_record_batch_positionally(
                            interim,
                            Arc::clone(&target_schema),
                        )?)
                    })
                    .collect::<PlanResult<Vec<_>>>()?
            };
            (target_schema, batches)
        } else if let [batch, ..] = batches.as_slice() {
            (batch.schema(), batches)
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
