// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use datafusion::catalog::Session;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::{Result, internal_datafusion_err};
use futures::future::BoxFuture;
use uuid::Uuid;

pub trait SessionExtension: Send + Sync + 'static {
    fn name() -> &'static str;
}

pub trait SessionExtensionAccessor {
    fn extension<T: SessionExtension>(&self) -> Result<Arc<T>>;
    fn session_config(&self) -> SessionConfig;
    fn runtime_env(&self) -> Arc<RuntimeEnv>;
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

/// The number of the attempt of the task that a plan is executed for, starting at 0.
///
/// A job runner that can attempt a task again puts this in the session configuration
/// of the task context of each attempt. A plan that is executed in another way is
/// attempted once and does not have it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskAttempt(pub usize);

impl TaskAttempt {
    /// Returns the number of the attempt of the task that the task context is for.
    pub fn of(context: &TaskContext) -> Option<usize> {
        let attempt = context.session_config().get_extension::<Self>()?;
        Some(attempt.0)
    }
}

/// What a task tells the commit of its job when the task has succeeded,
/// for example the files that the task has staged for a write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskCommitMessage {
    /// The [`JobCommit::id`] of the commit that the message is for.
    pub commit: Uuid,
    pub payload: Vec<u8>,
}

/// The commit messages of one attempt of a task.
///
/// Whoever runs the task puts this in the session configuration of the task
/// context, takes the messages when the task has ended, and gives them to
/// the commit of the job, which is run or aborted when the job has ended.
/// A message that is added belongs to the job from then on. A message that
/// is refused, since the task has ended already, stays with its sender.
#[derive(Debug)]
pub struct TaskCommitMessages {
    /// `None` when the task has ended.
    messages: Mutex<Option<Vec<TaskCommitMessage>>>,
}

impl Default for TaskCommitMessages {
    fn default() -> Self {
        Self {
            messages: Mutex::new(Some(vec![])),
        }
    }
}

impl TaskCommitMessages {
    /// Returns the commit messages of the task that the task context is for.
    pub fn of(context: &TaskContext) -> Option<Arc<Self>> {
        context.session_config().get_extension::<Self>()
    }

    fn messages(&self) -> MutexGuard<'_, Option<Vec<TaskCommitMessage>>> {
        self.messages.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds a message, or returns it when the task has ended.
    pub fn add(&self, message: TaskCommitMessage) -> Result<(), TaskCommitMessage> {
        match &mut *self.messages() {
            Some(messages) => {
                messages.push(message);
                Ok(())
            }
            None => Err(message),
        }
    }

    /// Ends the task and returns its messages. No message is added after this.
    pub fn end(&self) -> Vec<TaskCommitMessage> {
        self.messages().take().unwrap_or_default()
    }
}

/// The part of a job that takes effect only when the job has succeeded,
/// for example the publication of the files of a write.
///
/// Whoever runs the job calls [`Self::commit`] once, with the messages of
/// the last attempt of each task, when the last attempt of every task has
/// succeeded. It calls [`Self::abort`] with the messages of all other attempts,
/// and with all messages when the job has failed or is canceled, also for
/// a message that arrives after the job has ended.
pub trait JobCommit: Debug + Send + Sync {
    fn id(&self) -> Uuid;

    /// Makes the work of the tasks visible. The returned work runs to its end
    /// in a task of its own once it is polled.
    fn commit(&self, messages: Vec<Vec<u8>>) -> BoxFuture<'static, Result<()>>;

    /// Removes the work of the tasks. `ended` tells whether the job has ended,
    /// so that no task of the job is still working. The work starts when
    /// the returned future is polled, and it runs to its end from then on.
    fn abort(&self, messages: Vec<Vec<u8>>, ended: bool) -> BoxFuture<'static, ()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(payload: &[u8]) -> TaskCommitMessage {
        TaskCommitMessage {
            commit: Uuid::from_u128(1),
            payload: payload.to_vec(),
        }
    }

    #[test]
    fn test_task_commit_messages() {
        let messages = TaskCommitMessages::default();
        assert_eq!(messages.add(message(b"a")), Ok(()));
        assert_eq!(messages.add(message(b"b")), Ok(()));
        // The messages are returned in the order in which they were added.
        assert_eq!(messages.end(), vec![message(b"a"), message(b"b")]);
        // A message that is added after the end is returned to its sender.
        assert_eq!(messages.add(message(b"c")), Err(message(b"c")));
        assert_eq!(messages.end(), vec![]);

        // A task without messages.
        let messages = TaskCommitMessages::default();
        assert_eq!(messages.end(), vec![]);
        assert_eq!(messages.add(message(b"a")), Err(message(b"a")));
    }

    #[test]
    fn test_task_commit_messages_of_task_context() -> Result<()> {
        let messages = Arc::new(TaskCommitMessages::default());
        assert!(TaskCommitMessages::of(&TaskContext::default()).is_none());
        let context = task_context_with_extension(&TaskContext::default(), Arc::clone(&messages));
        let found = TaskCommitMessages::of(&context)
            .ok_or_else(|| internal_datafusion_err!("missing commit messages"))?;
        assert!(Arc::ptr_eq(&found, &messages));
        assert_eq!(found.add(message(b"a")), Ok(()));
        assert_eq!(messages.end(), vec![message(b"a")]);
        Ok(())
    }
}
