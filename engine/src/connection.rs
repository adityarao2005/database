//! Connection wrappers, parameter values, and exclusive transaction guards.

use std::marker::PhantomData;

use async_trait::async_trait;

use crate::engine::Engine;

use crate::helpers::{
    ResultSet, Value,
    errors::{ExecutionError, TransactionError},
};

/// Executes SQL using the session's current transaction context.
#[async_trait]
pub trait Executable: Send {
    /// Executes SQL with ordered parameters bound to positional `?` placeholders.
    ///
    /// Backends must bind values separately from SQL text. Outside an explicit
    /// transaction, execution uses autocommit.
    ///
    /// # Errors
    /// Returns a backend error for invalid SQL, binding failures, or execution failures.
    async fn execute(&mut self, query: &str, values: &[Value])
    -> Result<ResultSet, ExecutionError>;
}

/// Backend implementation of one logical database session.
///
/// Commit is awaited; backend rollback is synchronous. Constructing an async
/// begin/commit future does not start it. Once a polled commit takes ownership,
/// cancellation must either finish safely or discard unpublished work and release
/// resources; it must not leave a reusable session with uncertain state. Backends
/// serialize subsequent work behind any pending cleanup, or invalidate the session.
/// Cancellation of startup must likewise leave no untracked transaction/resources.
/// The wrappers do not schedule independent work or enforce provider cleanup.
#[async_trait]
pub trait ConnectionHandle: Executable {
    /// Starts a transaction, returning a backend error if startup fails.
    async fn begin_transaction(&mut self) -> Result<(), TransactionError>;
    /// Commits the active transaction, awaiting the backend result.
    /// Cancellation after ownership transfer must preserve the cleanup contract.
    async fn commit_transaction(&mut self) -> Result<(), TransactionError>;
    /// Rolls back the active transaction synchronously, returning its outcome.
    fn rollback_transaction(&mut self) -> Result<(), TransactionError>;
}

/// An owned session wrapping a backend-specific handle.
///
/// The connection cannot outlive its creating engine.
/// Dropping this wrapper drops its backend handle. If a transaction guard is
/// alive, Rust's borrow rules require that guard to be dropped first; an
/// unfinished guard requests rollback before the connection can be dropped.
pub struct Connection<'engine, H: ConnectionHandle> {
    handle: H,
    _engine: PhantomData<&'engine ()>,
}

impl<'engine, H: ConnectionHandle> Connection<'engine, H> {
    /// Wraps an initialized handle, borrowing its creating engine until closure.
    ///
    /// The engine reference is a lifetime witness; the handle supplies backend state.
    pub fn new<E: Engine + ?Sized>(handle: H, _engine: &'engine E) -> Self {
        Self {
            handle,
            _engine: PhantomData,
        }
    }

    /// Starts a transaction that exclusively borrows this connection.
    ///
    /// # Errors
    /// Returns the backend error if transaction startup fails.
    pub async fn begin_transaction(&mut self) -> Result<Transaction<'_, H>, TransactionError> {
        self.handle.begin_transaction().await?;
        Ok(Transaction::new(&mut self.handle))
    }
}

#[async_trait]
impl<H: ConnectionHandle> Executable for Connection<'_, H> {
    async fn execute(
        &mut self,
        query: &str,
        values: &[Value],
    ) -> Result<ResultSet, ExecutionError> {
        self.handle.execute(query, values).await
    }
}

/// An exclusive transaction guard created by [`Connection::begin_transaction`].
///
/// Commit and rollback consume the guard. Dropping an unfinished guard invokes
/// synchronous backend rollback; backends own resource cleanup and session safety.
/// Rollback failures during drop cannot be returned to the caller.
///
/// A live transaction prevents other operations on the connection:
///
/// ```compile_fail
/// use engine::connection::{Connection, ConnectionHandle, Executable};
/// async fn exclusive<H: ConnectionHandle>(connection: &mut Connection<'_, H>) {
///     let mut tx = connection.begin_transaction().await.unwrap();
///     let _ = connection.execute("SELECT 1", &[]).await;
///     let _ = tx.execute("SELECT 1", &[]).await;
/// }
/// ```
///
/// Commit consumes the transaction:
///
/// ```compile_fail
/// use engine::connection::{Transaction, ConnectionHandle};
/// async fn consumed<H: ConnectionHandle>(tx: Transaction<'_, H>) {
///     tx.commit().await.unwrap();
///     tx.rollback().await.unwrap();
/// }
/// ```
pub struct Transaction<'conn, H: ConnectionHandle> {
    handle: &'conn mut H,
    // True after commit cleanup responsibility transfers, or rollback returns.
    finished: bool,
}

#[async_trait]
impl<H: ConnectionHandle> Executable for Transaction<'_, H> {
    async fn execute(
        &mut self,
        query: &str,
        values: &[Value],
    ) -> Result<ResultSet, ExecutionError> {
        self.handle.execute(query, values).await
    }
}

impl<'conn, H: ConnectionHandle> Transaction<'conn, H> {
    fn new(handle: &'conn mut H) -> Self {
        Self {
            handle,
            finished: false,
        }
    }

    /// Consumes the guard and awaits backend commit.
    ///
    /// Dropping this future before polling drops the unfinished guard and requests
    /// rollback. Once polled, cleanup responsibility transfers to the backend;
    /// cancellation does not trigger a second rollback from this guard. The backend
    /// must finish safely or discard unpublished work and protect session reuse.
    /// Lack of confirmation does not establish whether a commit persisted.
    ///
    /// # Errors
    /// Returns a backend transaction error; the commit outcome may be uncertain.
    pub async fn commit(mut self) -> Result<(), TransactionError> {
        // Once polled, commit transfers completion responsibility to the backend.
        // Cancelling the wait must not trigger rollback from this guard's Drop.
        self.finished = true;
        self.handle.commit_transaction().await
    }

    /// Consumes the guard and invokes synchronous backend rollback when polled.
    ///
    /// Dropping this future before polling also drops the unfinished guard and
    /// requests rollback. The backend call has no async suspension point.
    ///
    /// # Errors
    /// Returns a backend transaction error if rollback fails.
    pub async fn rollback(mut self) -> Result<(), TransactionError> {
        let value = self.handle.rollback_transaction();
        self.finished = true;
        return value;
    }
}

impl<H: ConnectionHandle> Drop for Transaction<'_, H> {
    fn drop(&mut self) {
        if !self.finished {
            // If the transaction is dropped without explicitly committing or rolling back,
            // we should roll it back to ensure data consistency.
            let _ = self.handle.rollback_transaction();
        }
    }
}
