// SPDX-License-Identifier: Apache-2.0

mod actor;
mod client;
mod debug;
pub(crate) mod entrypoint;
pub(crate) mod peer_tracker;
mod server;
mod session;

#[expect(clippy::allow_attributes)]
pub(crate) mod r#gen {
    tonic::include_proto!("sail.worker");

    pub const FILE_DESCRIPTOR_SET: &[u8] =
        tonic::include_file_descriptor_set!("sail_worker_descriptor");
}

pub(crate) use actor::{WorkerActor, WorkerLocation, WorkerMessage, WorkerOptions};
pub(crate) use client::{WorkerClientSet, WorkerTaskBatch};
pub(crate) use r#gen::worker_service_client::WorkerServiceClient;
pub(crate) use session::{
    WorkerStorageSession, WorkerStorageSessions, create_job_context_with_storage,
    storage_credential_fetch,
};
