// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use datafusion::catalog::Session;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::{Result, internal_datafusion_err};
use futures::future::BoxFuture;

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

/// The commit messages of one attempt of a task. A message is what the task
/// tells the commit of its job when the task has succeeded, for example
/// the files that the task has staged for a write.
///
/// Whoever runs the task puts this in the session configuration of the task
/// context, takes the messages when the task has ended, and gives them to
/// the commit of the job, which is run or aborted when the job has ended.
/// A message that is added belongs to the job from then on. A message that
/// is refused stays with its sender.
#[derive(Debug)]
pub struct TaskCommitMessages {
    /// `None` when the task has ended.
    messages: Mutex<Option<Vec<Vec<u8>>>>,
    /// The largest number of bytes that the messages of the task can have.
    limit: usize,
}

/// Why a commit message of a task is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskCommitMessageRefusal {
    /// The task has ended already.
    TaskEnded,
    /// The messages of the task would have more bytes than whoever runs
    /// the task can take, which is the limit.
    TooLarge { limit: usize },
}

impl Default for TaskCommitMessages {
    fn default() -> Self {
        Self::with_limit(usize::MAX)
    }
}

impl TaskCommitMessages {
    /// Creates the commit messages of a task whose runner can take at most
    /// `limit` bytes of messages, for example since it sends them in a request
    /// of a limited size.
    pub fn with_limit(limit: usize) -> Self {
        Self {
            messages: Mutex::new(Some(vec![])),
            limit,
        }
    }

    /// Returns the commit messages of the task that the task context is for.
    pub fn of(context: &TaskContext) -> Option<Arc<Self>> {
        context.session_config().get_extension::<Self>()
    }

    fn messages(&self) -> MutexGuard<'_, Option<Vec<Vec<u8>>>> {
        self.messages.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds a message, or refuses it.
    pub fn add(&self, message: Vec<u8>) -> Result<(), TaskCommitMessageRefusal> {
        let Some(messages) = &mut *self.messages() else {
            return Err(TaskCommitMessageRefusal::TaskEnded);
        };
        let size: usize = messages.iter().map(Vec::len).sum();
        if size.saturating_add(message.len()) > self.limit {
            return Err(TaskCommitMessageRefusal::TooLarge { limit: self.limit });
        }
        messages.push(message);
        Ok(())
    }

    /// Ends the task and returns its messages. No message is added after this.
    pub fn end(&self) -> Vec<Vec<u8>> {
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
    /// Makes the work of the tasks visible. The returned work runs to its end
    /// in a task of its own once it is polled.
    fn commit(&self, messages: Vec<Vec<u8>>) -> BoxFuture<'static, Result<()>>;

    /// Removes the work of the tasks. `ended` tells whether the job has ended,
    /// and the work of the tasks that have not sent a message is removed as
    /// well then. This is also called with no messages after the commit of
    /// a job that has attempted a task more than once. Tasks of the job that
    /// are canceled can still be working then, and they remove their own work. The work starts when the returned future is
    /// polled, and it runs to its end from then on.
    fn abort(&self, messages: Vec<Vec<u8>>, ended: bool) -> BoxFuture<'static, ()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(payload: &[u8]) -> Vec<u8> {
        payload.to_vec()
    }

    #[test]
    fn test_task_commit_messages() {
        let messages = TaskCommitMessages::default();
        assert_eq!(messages.add(message(b"a")), Ok(()));
        assert_eq!(messages.add(message(b"b")), Ok(()));
        // The messages are returned in the order in which they were added.
        assert_eq!(messages.end(), vec![message(b"a"), message(b"b")]);
        // A message that is added after the end is refused.
        let ended = Err(TaskCommitMessageRefusal::TaskEnded);
        assert_eq!(messages.add(message(b"c")), ended);
        assert!(messages.end().is_empty());

        // A task without messages.
        let messages = TaskCommitMessages::default();
        assert!(messages.end().is_empty());
        assert_eq!(messages.add(message(b"a")), ended);
    }

    #[test]
    fn test_task_commit_messages_with_limit() {
        let messages = TaskCommitMessages::with_limit(3);
        let too_large = Err(TaskCommitMessageRefusal::TooLarge { limit: 3 });
        assert_eq!(messages.add(message(b"abcd")), too_large);
        assert_eq!(messages.add(message(b"ab")), Ok(()));
        // The limit is for all messages of the task together.
        assert_eq!(messages.add(message(b"cd")), too_large);
        assert_eq!(messages.add(message(b"c")), Ok(()));
        assert_eq!(messages.end(), vec![message(b"ab"), message(b"c")]);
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
