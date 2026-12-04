// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::{Result, internal_datafusion_err};
use sail_common::runtime::RuntimeHandle;

pub trait SessionExtension: Send + Sync + 'static {
    fn name() -> &'static str;
}

impl SessionExtension for RuntimeHandle {
    fn name() -> &'static str {
        "RuntimeHandle"
    }
}

pub trait SessionExtensionAccessor {
    fn extension<T: SessionExtension>(&self) -> Result<Arc<T>>;
    fn session_config(&self) -> SessionConfig;
    fn runtime_env(&self) -> Arc<RuntimeEnv>;

    /// Returns the session [`RuntimeHandle`] extension, falling back to the current Tokio runtime
    /// when one is active.
    fn try_runtime_handle(&self) -> Option<RuntimeHandle> {
        self.extension::<RuntimeHandle>()
            .ok()
            .map(|runtime| (*runtime).clone())
            .or_else(|| RuntimeHandle::try_current().ok())
    }

    /// Returns the session [`RuntimeHandle`] extension, falling back to the current Tokio runtime.
    fn runtime_handle(&self) -> RuntimeHandle {
        self.try_runtime_handle()
            .unwrap_or_else(RuntimeHandle::current)
    }
}

/// Returns the [`RuntimeHandle`] extension from `config`, falling back to the current Tokio runtime
/// when one is active.
pub fn runtime_handle_from_config(config: &SessionConfig) -> Option<RuntimeHandle> {
    config
        .get_extension::<RuntimeHandle>()
        .map(|runtime| (*runtime).clone())
        .or_else(|| RuntimeHandle::try_current().ok())
}

impl SessionExtensionAccessor for SessionContext {
    fn extension<T: SessionExtension>(&self) -> Result<Arc<T>> {
        self.state_ref()
            .read()
            .config()
            .get_extension::<T>()
            .ok_or_else(|| internal_datafusion_err!("session extension not found: {}", T::name()))
    }

    fn session_config(&self) -> SessionConfig {
        self.state_ref().read().config().clone()
    }

    fn runtime_env(&self) -> Arc<RuntimeEnv> {
        self.state_ref().read().runtime_env().clone()
    }
}

impl SessionExtensionAccessor for SessionState {
    fn extension<T: SessionExtension>(&self) -> Result<Arc<T>> {
        self.config()
            .get_extension::<T>()
            .ok_or_else(|| internal_datafusion_err!("session extension not found: {}", T::name()))
    }

    fn session_config(&self) -> SessionConfig {
        self.config().clone()
    }

    fn runtime_env(&self) -> Arc<RuntimeEnv> {
        self.runtime_env().clone()
    }
}

impl SessionExtensionAccessor for &dyn Session {
    fn extension<T: SessionExtension>(&self) -> Result<Arc<T>> {
        self.config()
            .get_extension::<T>()
            .ok_or_else(|| internal_datafusion_err!("session extension not found: {}", T::name()))
    }

    fn session_config(&self) -> SessionConfig {
        self.config().clone()
    }

    fn runtime_env(&self) -> Arc<RuntimeEnv> {
        Session::runtime_env(*self).clone()
    }
}

impl SessionExtensionAccessor for TaskContext {
    fn extension<T: SessionExtension>(&self) -> Result<Arc<T>> {
        self.session_config()
            .get_extension::<T>()
            .ok_or_else(|| internal_datafusion_err!("session extension not found: {}", T::name()))
    }

    fn session_config(&self) -> SessionConfig {
        self.session_config().clone()
    }

    fn runtime_env(&self) -> Arc<RuntimeEnv> {
        self.runtime_env().clone()
    }
}

/// Returns a task context that has the extension in its session configuration
/// and that is the given task context otherwise.
pub fn task_context_with_extension<T: Send + Sync + 'static>(
    context: &TaskContext,
    extension: Arc<T>,
) -> Arc<TaskContext> {
    Arc::new(TaskContext::new(
        context.task_id(),
        context.session_id(),
        context.session_config().clone().with_extension(extension),
        context.scalar_functions().clone(),
        context.higher_order_functions().clone(),
        context.aggregate_functions().clone(),
        context.window_functions().clone(),
        context.runtime_env(),
    ))
}

/// The 0-based attempt number of the distributed task executing a physical plan.
///
/// Distributed task runners attach this extension to each attempt's [`TaskContext`].
/// Plans executed outside a distributed task runner run a single attempt and omit it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskAttemptNumber(pub usize);

impl TaskAttemptNumber {
    /// Returns the 0-based attempt number of the task, if running inside a distributed task.
    pub fn of(context: &TaskContext) -> Option<usize> {
        context
            .session_config()
            .get_extension::<Self>()
            .map(|a| a.0)
    }
}

/// Disables batch coalescing in distributed shuffle readers so commit operators receive
/// each producer batch immediately as it arrives rather than buffering across producers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EagerShuffleRead;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_attempt_number_of_task_context() {
        assert_eq!(TaskAttemptNumber::of(&TaskContext::default()), None);
        let context =
            task_context_with_extension(&TaskContext::default(), Arc::new(TaskAttemptNumber(0)));
        assert_eq!(TaskAttemptNumber::of(&context), Some(0));
        let retried = task_context_with_extension(&context, Arc::new(TaskAttemptNumber(2)));
        assert_eq!(TaskAttemptNumber::of(&retried), Some(2));
    }
}
