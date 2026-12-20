// SPDX-License-Identifier: Apache-2.0

use std::pin::Pin;
use std::sync::Arc;

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt, SqlInfo, TicketStatementQuery};
use arrow_flight::{
    FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, Ticket,
};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::{FunctionRegistry, SendableRecordBatchStream, SessionState};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{Stream, StreamExt, stream};
use log::{debug, info};
use prost::Message;
use sail_common::runtime::HandleExt;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::job::JobService;
use sail_common_datafusion::session::time_zone::{
    session_ansi_mode, session_time_zone, set_spark_session_time_zone,
    set_spark_session_time_zone_and_ansi_mode, spark_session_ansi_mode,
};
use sail_plan::config::PlanConfig;
use sail_plan::resolve_and_execute_plan;
use sail_session::session_manager::SessionManager;
use sail_session::shutdown;
use sail_sql_analyzer::parser::{parse_native_config_value, parse_one_statement};
use sail_sql_analyzer::statement::from_ast_statement;
use sail_telemetry::metrics::MetricRegistry;
use sail_telemetry::telemetry::global_metrics;
use tokio::sync::Mutex;
use tonic::{Request, Response, Status, Streaming};

use crate::metrics::{MetricsRecordingContext, MetricsRecordingStream, StatementType};
use crate::session::FlightSession;
use crate::state::{QueryHandle, SailFlightSqlState};

pub struct SailFlightSqlService {
    session_manager: SessionManager,
    config: Arc<PlanConfig>,
    metrics: Option<Arc<MetricRegistry>>,
    state: Arc<Mutex<SailFlightSqlState>>,
}

impl SailFlightSqlService {
    pub fn new(session_manager: SessionManager) -> Self {
        let config = Arc::new(PlanConfig::default());
        let metrics = global_metrics().map(|m| m.registry);
        if metrics.is_some() {
            info!("OpenTelemetry metrics enabled for Flight SQL service");
        }
        SailFlightSqlService {
            session_manager,
            config,
            metrics,
            state: Arc::new(Mutex::new(SailFlightSqlState::new())),
        }
    }

    const DEFAULT_SESSION_ID: &'static str = "flight-default";
    const DEFAULT_USER_ID: &'static str = "flight-user";

    async fn handle_statement_query(
        sessions: SessionManager,
        config: Arc<PlanConfig>,
        metrics: Option<Arc<MetricRegistry>>,
        query: CommandStatementQuery,
    ) -> Result<(SchemaRef, SendableRecordBatchStream), Status> {
        debug!("get_flight_info_statement: {}", query.query);

        let statement = parse_one_statement(&query.query)
            .map_err(|e| Status::invalid_argument(format!("parse error: {e}")))?;
        let plan = from_ast_statement(statement)
            .map_err(|e| Status::invalid_argument(format!("plan conversion error: {e}")))?;
        let statement_type = match &plan {
            spec::Plan::Query(_) => StatementType::Query,
            spec::Plan::Command(_) => StatementType::Command,
        };

        let ctx = sessions
            .get_or_create_session_context(
                Self::DEFAULT_SESSION_ID.to_string(),
                Self::DEFAULT_USER_ID.to_string(),
            )
            .await
            .map_err(|e| Status::internal(format!("session error: {e}")))?;

        let resets_timezone = matches!(
            &plan,
            spec::Plan::Command(cmd)
                if matches!(
                    &cmd.node,
                    spec::CommandNode::ResetVariable { variable: None }
                        | spec::CommandNode::ResetVariable { variable: Some(v) }
                            if v.eq_ignore_ascii_case("datafusion.execution")
                                || v.eq_ignore_ascii_case("datafusion")
                )
        );
        if let spec::Plan::Command(cmd) = &plan {
            match &cmd.node {
                spec::CommandNode::SetVariable { variable, value }
                    if is_timezone_variable(variable) =>
                {
                    let unquoted =
                        parse_native_config_value(value).unwrap_or_else(|_| value.clone());
                    {
                        let state_ref = ctx.state_ref();
                        let mut state = state_ref.write();
                        set_spark_session_time_zone(state.config_mut().options_mut(), &unquoted)
                            .map_err(|e| Status::invalid_argument(e.to_string()))?;
                        update_config_dependent_functions(&mut state).map_err(|e| {
                            Status::internal(format!("session function update error: {e}"))
                        })?;
                    }
                    let schema: SchemaRef = Arc::new(Schema::empty());
                    let stream: SendableRecordBatchStream = Box::pin(
                        RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::empty()),
                    );
                    return Ok((schema, stream));
                }
                spec::CommandNode::ResetVariable {
                    variable: Some(variable),
                } if is_timezone_variable(variable) => {
                    {
                        let state_ref = ctx.state_ref();
                        let mut state = state_ref.write();
                        set_spark_session_time_zone(state.config_mut().options_mut(), "UTC")
                            .map_err(|e| Status::invalid_argument(e.to_string()))?;
                        update_config_dependent_functions(&mut state).map_err(|e| {
                            Status::internal(format!("session function update error: {e}"))
                        })?;
                    }
                    let schema: SchemaRef = Arc::new(Schema::empty());
                    let stream: SendableRecordBatchStream = Box::pin(
                        RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::empty()),
                    );
                    return Ok((schema, stream));
                }
                _ => {}
            }
        }

        let (time_zone, ansi_mode) = {
            let state_ref = ctx.state_ref();
            let state = state_ref.read();
            let options = state.config().options();
            (
                session_time_zone(options).map(str::to_string),
                session_ansi_mode(options),
            )
        };
        let mut plan_config = (*config).clone();
        plan_config.ansi_mode = ansi_mode;
        if let Some(time_zone) = time_zone {
            plan_config = plan_config
                .with_session_timezone(time_zone.as_str())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        }
        let config = Arc::new(plan_config);
        let (plan, _) = resolve_and_execute_plan(&ctx, config, plan)
            .await
            .map_err(|e| Status::internal(format!("plan error: {e}")))?;
        let schema = plan.schema();
        let service = ctx
            .extension::<JobService>()
            .map_err(|e| Status::internal(format!("job service not found: {e}")))?;
        let session = ctx
            .extension::<FlightSession>()
            .map_err(|e| Status::internal(format!("session not found: {e}")))?;
        let stream = service
            .runner()
            .execute(&ctx, plan)
            .await
            .map_err(|e| Status::internal(format!("execution error: {e}")))?;

        let stream: SendableRecordBatchStream = if let Some(metrics) = metrics {
            Box::pin(MetricsRecordingStream::new(
                stream,
                metrics,
                MetricsRecordingContext {
                    session_id: session.session_id.clone(),
                    statement_type,
                },
            ))
        } else {
            stream
        };

        let stream: SendableRecordBatchStream = match statement_type {
            StatementType::Query => stream,
            StatementType::Command => {
                // execute command eagerly and store the result stream in memory
                let mut stream = stream;
                let mut batches = Vec::new();
                while let Some(result) = stream.next().await {
                    batches.push(
                        result.map_err(|e| Status::internal(format!("execution error: {e}")))?,
                    );
                }
                let needs_sync = {
                    let state_ref = ctx.state_ref();
                    let state = state_ref.read();
                    let options = state.config().options();
                    let current_ansi = options.execution.enable_ansi_mode;
                    if resets_timezone {
                        Some(("UTC".to_string(), current_ansi))
                    } else if spark_session_ansi_mode(options) != Some(current_ansi) {
                        Some((
                            session_time_zone(options).unwrap_or("UTC").to_string(),
                            current_ansi,
                        ))
                    } else {
                        None
                    }
                };
                if let Some((tz, current_ansi)) = needs_sync {
                    let state_ref = ctx.state_ref();
                    let mut state = state_ref.write();
                    set_spark_session_time_zone_and_ansi_mode(
                        state.config_mut().options_mut(),
                        &tz,
                        current_ansi,
                    )
                    .map_err(|e| Status::internal(format!("session config sync error: {e}")))?;
                    update_config_dependent_functions(&mut state).map_err(|e| {
                        Status::internal(format!("session function update error: {e}"))
                    })?;
                }
                Box::pin(RecordBatchStreamAdapter::new(
                    schema.clone(),
                    stream::iter(batches.into_iter().map(Ok)),
                ))
            }
        };

        Ok((schema, stream))
    }
}

#[tonic::async_trait]
impl FlightSqlService for SailFlightSqlService {
    type FlightService = SailFlightSqlService;

    async fn do_handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        // Note: not all clients perform handshake with the server.
        debug!("handshake received from client");
        let response = HandshakeResponse {
            protocol_version: 0,
            payload: Default::default(),
        };
        let output = stream::iter(vec![Ok(response)]);
        Ok(Response::new(Box::pin(output)))
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let (schema, stream) = self
            .session_manager
            .run_query(Self::handle_statement_query(
                self.session_manager.clone(),
                self.config.clone(),
                self.metrics.clone(),
                query,
            ))
            .await?;
        let handle = QueryHandle::new();
        let ticket = TicketStatementQuery {
            statement_handle: handle.as_bytes().to_vec().into(),
        };
        let ticket = ticket.as_any().encode_to_vec();

        let endpoint = FlightEndpoint {
            ticket: Some(Ticket {
                ticket: ticket.into(),
            }),
            location: vec![],
            expiration_time: None,
            app_metadata: Default::default(),
        };

        let info = FlightInfo::new()
            .with_endpoint(endpoint)
            .with_descriptor(request.into_inner())
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(format!("schema error: {e}")))?;
        self.state.lock().await.add_stream(handle.clone(), stream);
        debug!("query execution started with handle {handle}");
        Ok(Response::new(info))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let handle = QueryHandle::try_from(ticket.statement_handle.as_ref())?;
        debug!("do_get_statement: {handle}");

        let stream = self
            .state
            .lock()
            .await
            .remove_stream(&handle)
            .ok_or_else(|| {
                Status::not_found(format!(
                    "query handle not found or already consumed: {handle}"
                ))
            })?;
        let schema = stream.schema();

        let output = stream.map(|result| {
            result.map_err(|e| arrow_flight::error::FlightError::ExternalError(Box::new(e)))
        });
        let output = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(output)
            .map(|result| result.map_err(|e| Status::internal(format!("encoding error: {e}"))));
        let output = self
            .session_manager
            .runtime()
            .compute()
            .spawn_stream(output, |e| {
                Status::internal(format!("query stream task failed: {e}"))
            });

        Ok(Response::new(Box::pin(shutdown::cancel_stream(
            self.session_manager.query_cancellation(),
            output,
        ))))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

fn is_timezone_variable(variable: &str) -> bool {
    variable.eq_ignore_ascii_case("timezone")
        || variable.eq_ignore_ascii_case("time.zone")
        || variable.eq_ignore_ascii_case("datafusion.execution.time_zone")
        || variable.eq_ignore_ascii_case("spark.sql.session.timeZone")
}

fn update_config_dependent_functions(state: &mut SessionState) -> datafusion::common::Result<()> {
    let options = state.config().options();
    let functions: Vec<_> = state
        .scalar_functions()
        .values()
        .filter_map(|function| function.inner().with_updated_config(options).map(Arc::new))
        .collect();
    for function in functions {
        state.register_udf(function)?;
    }
    Ok(())
}
