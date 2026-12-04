// SPDX-License-Identifier: Apache-2.0

//! Process runtime isolation between control-plane/I/O work and DataFusion computation.
//!
//! Sail runs two Tokio runtimes managed by [`RuntimeManager`]:
//! - `primary`: hosts RPC servers, actors, shutdown and heartbeat loops, object store and
//!   catalog I/O, shuffle transport, and detached cleanup tasks.
//! - `compute`: hosts DataFusion query planning and execution, Arrow/Flight codecs, and
//!   Python UDF execution.
//!
//! Keeping these pools separate prevents long-running or non-yielding query work from
//! starving I/O, heartbeats, and shutdown handling. On shutdown, `compute` is dropped
//! before `primary` so in-flight query tasks can still complete cleanup I/O.
//!
//! Use [`HandleExt`] methods on `runtime.primary()` or `runtime.compute()` to cross
//! runtime boundaries with explicit cancellation semantics:
//! - [`HandleExt::run`]: cancellable await that short-circuits when already on the target runtime.
//! - [`HandleExt::spawn_abortable`]: always spawns a task that aborts on drop (for panic isolation
//!   or eager work).
//! - [`HandleExt::spawn_detached`]: spawns a task that runs to completion even if the caller drops
//!   the handle (for writes, commits, and `Drop` cleanup).
//! - [`HandleExt::spawn_stream`] and [`HandleExt::spawn_stream_with`]: lazily poll a fallible
//!   stream on the target runtime from the first read, cancel the producer on drop, and convert
//!   producer task failures into terminal error items.

use std::future::Future;

use fastrace::Span;
use fastrace::collector::SpanContext;
use fastrace::future::FutureExt;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use tokio::runtime::{Handle, Runtime, TryCurrentError};
use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::task::AbortOnDropHandle;

use crate::config::RuntimeConfig;
use crate::error::{CommonError, CommonResult};

#[derive(Debug)]
pub struct RuntimeManager {
    // Drop compute first so primary I/O remains available while query tasks shut down.
    compute: Runtime,
    primary: Runtime,
}

impl RuntimeManager {
    /// Attempts to initialize a new RuntimeManager instance.
    ///
    /// # Arguments
    ///
    /// * `config` - The runtime configuration to use.
    ///
    /// # Errors
    ///
    /// Returns a `CommonError` if the runtime manager fails to initialize.
    pub fn try_new(config: &RuntimeConfig) -> CommonResult<Self> {
        let primary = Self::build_runtime("sail-primary", config.stack_size)?;
        let compute = Self::build_runtime("sail-compute", config.stack_size)?;
        Ok(Self { primary, compute })
    }

    pub fn handle(&self) -> RuntimeHandle {
        let primary = self.primary.handle().clone();
        let compute = self.compute.handle().clone();
        RuntimeHandle { primary, compute }
    }

    fn build_runtime(name: &'static str, stack_size: usize) -> CommonResult<Runtime> {
        tokio::runtime::Builder::new_multi_thread()
            .thread_name(name)
            .thread_stack_size(stack_size)
            .enable_all()
            .build()
            .map_err(|e| CommonError::internal(e.to_string()))
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeHandle {
    primary: Handle,
    compute: Handle,
}

impl RuntimeHandle {
    pub fn new(primary: Handle, compute: Handle) -> Self {
        Self { primary, compute }
    }

    /// Creates a handle using the current Tokio runtime for both `primary` and `compute`.
    ///
    /// Intended for tests and fallbacks when no `RuntimeHandle` extension is registered.
    /// Panics if called outside a Tokio runtime.
    pub fn current() -> Self {
        let handle = Handle::current();
        Self::new(handle.clone(), handle)
    }

    /// Non-panicking counterpart to [`Self::current`].
    pub fn try_current() -> Result<Self, TryCurrentError> {
        let handle = Handle::try_current()?;
        Ok(Self::new(handle.clone(), handle))
    }

    /// Runs servers, actors, I/O, and control-plane tasks.
    pub fn primary(&self) -> &Handle {
        &self.primary
    }

    /// Runs DataFusion query planning, execution, and codecs.
    pub fn compute(&self) -> &Handle {
        &self.compute
    }
}

/// Extension methods for crossing Tokio runtime boundaries with explicit cancellation semantics.
pub trait HandleExt {
    /// Spawn a task on this runtime that aborts when the returned handle is dropped.
    ///
    /// Unlike [`Self::run`], this always spawns a new task so callers can rely on
    /// task isolation (such as catching panics) even when already on this runtime.
    /// Unlike the other [`HandleExt`] methods, this does not create a wrapper trace span,
    /// allowing callers to attach their own span directly.
    fn spawn_abortable<F>(&self, future: F) -> AbortOnDropHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static;

    /// Spawn a task on this runtime that continues running even if the caller drops
    /// the returned handle, preserving the active trace context.
    fn spawn_detached<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static;

    /// Run a future on this runtime, short-circuiting when already executing on it.
    /// Dropping the returned future aborts the spawned task.
    fn run<F>(&self, future: F) -> impl Future<Output = Result<F::Output, JoinError>> + Send
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static;

    /// Start polling a fallible stream on this runtime at the first read.
    /// Dropping the receiver cancels the producer, including when it is waiting for I/O.
    /// Producer task failures (such as panics or runtime shutdown) are yielded as an error
    /// item produced by `on_join_error`.
    fn spawn_stream<T, E, S, M>(
        &self,
        stream: S,
        on_join_error: M,
    ) -> BoxStream<'static, Result<T, E>>
    where
        T: Send + 'static,
        E: Send + 'static,
        S: Stream<Item = Result<T, E>> + Send + 'static,
        M: FnOnce(JoinError) -> E + Send + 'static;

    /// Start polling a fallible stream opened from owned `args` on this runtime at the first read.
    /// Dropping the receiver cancels the producer, including when it is waiting for I/O.
    /// Producer task failures (such as panics or runtime shutdown) are yielded as an error
    /// item produced by `on_join_error`.
    fn spawn_stream_with<T, E, A, F, M>(
        &self,
        args: A,
        open: F,
        on_join_error: M,
    ) -> BoxStream<'static, Result<T, E>>
    where
        T: Send + 'static,
        E: Send + 'static,
        A: Send + 'static,
        F: FnOnce(&A) -> BoxStream<'_, Result<T, E>> + Send + 'static,
        M: FnOnce(JoinError) -> E + Send + 'static;
}

impl HandleExt for Handle {
    fn spawn_abortable<F>(&self, future: F) -> AbortOnDropHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        AbortOnDropHandle::new(self.spawn(future))
    }

    fn spawn_detached<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let span = Span::enter_with_local_parent("HandleExt::spawn_detached");
        self.spawn(future.in_span(span))
    }

    async fn run<F>(&self, future: F) -> Result<F::Output, JoinError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        if Handle::try_current().is_ok_and(|current| current.id() == self.id()) {
            Ok(future.await)
        } else {
            let span = Span::enter_with_local_parent("HandleExt::run");
            self.spawn_abortable(future.in_span(span)).await
        }
    }

    fn spawn_stream<T, E, S, M>(
        &self,
        stream: S,
        on_join_error: M,
    ) -> BoxStream<'static, Result<T, E>>
    where
        T: Send + 'static,
        E: Send + 'static,
        S: Stream<Item = Result<T, E>> + Send + 'static,
        M: FnOnce(JoinError) -> E + Send + 'static,
    {
        self.spawn_stream_with((), move |_| Box::pin(stream), on_join_error)
    }

    fn spawn_stream_with<T, E, A, F, M>(
        &self,
        args: A,
        open: F,
        on_join_error: M,
    ) -> BoxStream<'static, Result<T, E>>
    where
        T: Send + 'static,
        E: Send + 'static,
        A: Send + 'static,
        F: FnOnce(&A) -> BoxStream<'_, Result<T, E>> + Send + 'static,
        M: FnOnce(JoinError) -> E + Send + 'static,
    {
        let handle = self.clone();
        let creation_parent = SpanContext::current_local_parent();
        async_stream::stream! {
            let span = match Span::enter_with_local_parent("HandleExt::spawn_stream") {
                span if SpanContext::from_span(&span).is_some() => span,
                _ => match creation_parent {
                    Some(parent) => Span::root("HandleExt::spawn_stream", parent),
                    None => Span::noop(),
                },
            };
            let (tx, mut rx) = mpsc::channel(1);
            let task = handle.spawn_abortable(
                async move {
                    let mut stream = open(&args);
                    while let Some(item) = stream.next().await {
                        if tx.send(item).await.is_err() {
                            break;
                        }
                    }
                }
                .in_span(span),
            );
            while let Some(item) = rx.recv().await {
                yield item;
            }
            if let Err(error) = task.await {
                yield Err(on_join_error(error));
            }
        }
        .boxed()
    }
}

/// Register shutdown signals before a standalone Sail process starts serving.
pub fn stop_signal() -> std::io::Result<impl Future<Output = ()>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        Ok(async move {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
        })
    }

    #[cfg(windows)]
    {
        let mut interrupt = tokio::signal::windows::ctrl_c()?;
        Ok(async move {
            interrupt.recv().await;
        })
    }
}
