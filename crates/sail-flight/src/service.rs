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
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{Stream, StreamExt, stream};
use log::{debug, info};
use prost::Message;
use sail_common::runtime::HandleExt;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::job::JobService;
use sail_plan::config::PlanConfig;
use sail_plan::resolve_and_execute_plan_with_config;
use sail_session::session_manager::SessionManager;
use sail_session::shutdown;
use sail_session::unified_planner::Planner;
use sail_sql_analyzer::parser::parse_one_statement;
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
        // Flight has no Spark session config store: propagate both the DataFusion time zone
        // (set via `SET timezone`) and ANSI mode so resolver, optimizer, and execution agree.
        let (time_zone, enable_ansi_mode) = {
            let state_ref = ctx.state_ref();
            let state = state_ref.read();
            let execution = &state.config().options().execution;
            (execution.time_zone.clone(), execution.enable_ansi_mode)
        };
        let mut plan_config = (*config).clone();
        plan_config.ansi_mode = enable_ansi_mode;
        if let Some(time_zone) = time_zone {
            plan_config = plan_config
                .with_session_timezone(time_zone.as_str())
                .map_err(|e| Status::invalid_argument(format!("time zone error: {e}")))?;
        }
        let config = Arc::new(plan_config);
        let (plan, session_config) = match Planner::from_context(&ctx).as_ref() {
            Planner::Legacy => {
                let (plan, _, session_config) =
                    resolve_and_execute_plan_with_config(&ctx, config, plan)
                        .await
                        .map_err(|e| Status::internal(format!("plan error: {e}")))?;
                (plan, Some(session_config))
            }
            Planner::Unified(unified) => (
                unified
                    .build_physical_plan(&ctx, &plan)
                    .await
                    .map_err(|e| Status::internal(format!("plan error: {e}")))?,
                None,
            ),
        };
        let schema = plan.schema();
        let service = ctx
            .extension::<JobService>()
            .map_err(|e| Status::internal(format!("job service not found: {e}")))?;
        let session = ctx
            .extension::<FlightSession>()
            .map_err(|e| Status::internal(format!("session not found: {e}")))?;
        let stream = service
            .runner()
            .execute_with_config(&ctx, plan, session_config)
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
