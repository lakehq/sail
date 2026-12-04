// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_flight::FlightData;
use arrow_flight::decode::FlightRecordBatchStream;
use datafusion::arrow::datatypes::SchemaRef;
use futures::{Stream, TryStreamExt};
use prost::Message;
use sail_common::runtime::{HandleExt, RuntimeHandle};
use sail_common_datafusion::array::record_batch::cast_record_batch_positionally;
use sail_common_datafusion::error::RemoteError;
use tokio::sync::OnceCell;

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{DriverId, TaskStreamKeySet};
use crate::rpc::{ClientBuilder, ClientOptions};
use crate::stream::error::TaskStreamError;
use crate::stream::r#gen::{DriverTaskStreamTicket, TaskStreamTicket};
use crate::stream::reader::TaskStreamSource;
use crate::stream::service::transport::FlightClient;

#[derive(Clone, Copy, Debug)]
pub enum TaskStreamOwner {
    Driver { driver_id: DriverId },
    Worker,
}

#[derive(Clone)]
pub struct TaskStreamFlightClient {
    inner: Arc<TaskStreamFlightClientInner>,
}

struct TaskStreamFlightClientInner {
    options: ClientOptions,
    client: OnceCell<FlightClient>,
    owner: TaskStreamOwner,
    runtime: RuntimeHandle,
}

impl TaskStreamFlightClient {
    pub fn new(options: ClientOptions, owner: TaskStreamOwner, runtime: RuntimeHandle) -> Self {
        Self {
            inner: Arc::new(TaskStreamFlightClientInner {
                options,
                client: OnceCell::new(),
                owner,
                runtime,
            }),
        }
    }

    /// Fetches the streams in one request. Their data is received in arbitrary order.
    /// The driver serves a single stream per request.
    pub async fn fetch_task_streams(
        &self,
        keys: TaskStreamKeySet,
        schema: SchemaRef,
    ) -> ExecutionResult<TaskStreamSource> {
        let ticket = TaskStreamTicket {
            job_id: keys.job_id.into(),
            stage: keys.stage as u64,
            partition: keys.tasks.iter().map(|x| x.0 as u64).collect(),
            attempt: keys.tasks.iter().map(|x| x.1 as u64).collect(),
            channel: keys.channels.iter().map(|&x| x as u64).collect(),
            release: keys.release,
        };
        let ticket = match self.inner.owner {
            TaskStreamOwner::Driver { driver_id } => {
                let ticket = DriverTaskStreamTicket {
                    driver_id: driver_id.into(),
                    stream: Some(ticket),
                };
                ticket.encode_to_vec()
            }
            TaskStreamOwner::Worker => ticket.encode_to_vec(),
        };
        let request = arrow_flight::Ticket {
            ticket: ticket.into(),
        };
        // Open the Flight connection and send DoGet on the primary runtime so the
        // HTTP/2 transport keeps running even when callers poll from compute.
        let inner = Arc::clone(&self.inner);
        let response = self
            .inner
            .runtime
            .primary()
            .run(async move {
                let mut client = inner
                    .client
                    .get_or_try_init(|| FlightClient::connect(&inner.options))
                    .await?
                    .clone();
                client.do_get(request).await.map_err(|status| {
                    match TaskStreamError::cause_from_status(&status) {
                        Some(cause) => ExecutionError::RemoteError(RemoteError { cause }),
                        None => ExecutionError::TonicStatusError(status),
                    }
                })
            })
            .await??;
        Ok(decode_task_stream(
            response.into_inner(),
            schema,
            &self.inner.runtime,
        ))
    }
}

/// Decodes Flight data as a task stream with the given schema.
pub(super) fn decode_task_stream(
    stream: impl Stream<Item = Result<FlightData, tonic::Status>> + Send + 'static,
    schema: SchemaRef,
    runtime: &RuntimeHandle,
) -> TaskStreamSource {
    // Poll the gRPC body on the primary runtime. Decoding, decompression,
    // and schema casting run on the consumer runtime.
    let stream = runtime.primary().spawn_stream(stream, |e| {
        tonic::Status::internal(format!("task stream fetch failed: {e}"))
    });
    let stream = stream.map_err(|e| e.into());
    let stream = FlightRecordBatchStream::new_from_flight_data(stream).map_err(|e| e.into());
    // The Flight data encoder may have issue with the `LargeList` data type, causing
    // schema mismatch. As a workaround, here we cast the record batch to the expected schema.
    // https://github.com/apache/arrow-rs/issues/10291
    let stream = stream.and_then(move |batch| {
        let result = if batch.schema().as_ref() == schema.as_ref() {
            Ok(batch)
        } else {
            cast_record_batch_positionally(batch, schema.clone())
                .map_err(|e| TaskStreamError::External(Arc::new(e)))
        };
        futures::future::ready(result)
    });
    Box::pin(stream)
}
