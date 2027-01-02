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
use sail_common_datafusion::session::time_zone::session_time_zone;
use sail_plan::config::PlanConfig;
use sail_plan::resolve_and_execute_plan;
use sail_plan_service::config::ServicePlanConfig;
use sail_plan_service::migration::build_physical_plan_with_placement;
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
        // Flight has no Spark session time zone: read the effective session time zone
        // (preferring the Spark extension when present, otherwise `datafusion.execution.time_zone`,
        // which `SET timezone` updates) so the resolver and optimizer cannot disagree on it.
        let time_zone = {
            let state = ctx.state_ref();
            let state = state.read();
            session_time_zone(state.config().options()).map(ToOwned::to_owned)
        };
        let config = match &time_zone {
            Some(time_zone) => Arc::new(
                (*config)
                    .clone()
                    .with_session_timezone(time_zone.as_str())
                    .map_err(|e| Status::internal(format!("plan config error: {e}")))?,
            ),
            None => config,
        };
        let session = ctx
            .extension::<FlightSession>()
            .map_err(|e| Status::internal(format!("session not found: {e}")))?;
        let (schema, stream) = match Planner::from_context(&ctx).as_ref() {
            Planner::Legacy => {
                let plan = resolve_and_execute_plan(&ctx, config, plan, None)
                    .await
                    .map_err(|e| Status::internal(format!("plan error: {e}")))?;
                let schema = plan.schema();
                let service = ctx
                    .extension::<JobService>()
                    .map_err(|e| Status::internal(format!("job service not found: {e}")))?;
                let stream = service
                    .runner()
                    .execute(&ctx, plan)
                    .await
                    .map_err(|e| Status::internal(format!("execution error: {e}")))?;
                (schema, stream)
            }
            Planner::Unified(unified) => {
                let mut unified_config = ServicePlanConfig::from_session(&ctx);
                if let Some(tz) = &time_zone {
                    unified_config.session_timezone = tz.clone();
                }
                let built = build_physical_plan_with_placement(
                    &ctx,
                    &unified_config,
                    unified.kernels_for_config(&unified_config),
                    &plan,
                )
                .await
                .map_err(|e| Status::internal(format!("plan error: {e}")))?;
                let schema = built.plan.schema();
                let stream = unified
                    .execute_built_plan(&ctx, built)
                    .await
                    .map_err(|e| Status::internal(format!("execution error: {e}")))?;
                (schema, stream)
            }
        };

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
