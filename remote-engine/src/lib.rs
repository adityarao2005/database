//! Protocol-independent adapter from an owned remote session to the engine API.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use async_trait::async_trait;
use engine::{
    connection::{Connection, ConnectionHandle, Executable},
    engine::Engine,
    helpers::{
        ResultSet, Value,
        errors::{ConnectionError, ExecutionError, TransactionError},
    },
};

/// A configured endpoint. Each open creates a distinct logical session, even
/// when the connector shares a transport across connections.
#[async_trait]
pub trait Connector: Send + Sync {
    type Session: RemoteSession;

    /// Cancelled opens must release any session already allocated by the peer.
    async fn open(&self) -> Result<Self::Session, ConnectionError>;
}

/// One ordered conversation with a remote database.
///
/// Completion methods take ownership of cleanup on their first poll. Losing
/// the caller's future must leave that work running or invalidate the session.
/// Serialize later calls behind outstanding cleanup and reject reuse if it
/// cannot be confirmed. Never retry a write or commit with an unknown outcome.
#[async_trait]
pub trait RemoteSession: Send {
    /// Bind parameters separately. Returned rows must own their delivery resources.
    async fn execute(&mut self, sql: &str, values: &[Value]) -> Result<ResultSet, ExecutionError>;
    async fn begin(&mut self) -> Result<(), TransactionError>;
    async fn commit(&mut self) -> Result<(), TransactionError>;
    async fn rollback(&mut self) -> Result<(), TransactionError>;

    /// Accept cleanup responsibility without waiting for network I/O.
    fn request_rollback(&mut self);

    /// Close after any transferred completion. Abandon other in-flight work
    /// and discard any remaining transaction. Already returned rows stay owned.
    fn request_close(&mut self);
}

/// Pass this engine to [`engine::Client::new`] like any other backend.
pub struct RemoteEngine<C> {
    connector: C,
}

impl<C: Connector> RemoteEngine<C> {
    pub fn new(connector: C) -> Self {
        Self { connector }
    }
}

#[async_trait]
impl<C: Connector> Engine for RemoteEngine<C> {
    type Handle<'a>
        = RemoteConnection<C::Session>
    where
        Self: 'a;

    async fn connect<'a>(&'a self) -> Result<Connection<'a, Self::Handle<'a>>, ConnectionError> {
        let session = self.connector.open().await?;
        Ok(Connection::new(
            RemoteConnection {
                session: Some(CloseOnDrop(session)),
                aborted: None,
            },
            self,
        ))
    }
}

struct CloseOnDrop<S: RemoteSession>(S);

impl<S: RemoteSession> Drop for CloseOnDrop<S> {
    fn drop(&mut self) {
        self.0.request_close();
    }
}

/// Session handle created by [`RemoteEngine::connect`].
pub struct RemoteConnection<S: RemoteSession> {
    // Begin and execute take the session across the await. Cancelling either
    // closes it exactly once instead of handing unknown state to the next call.
    session: Option<CloseOnDrop<S>>,
    // Results retain only the flag for the transaction that produced them.
    aborted: Option<Arc<AtomicBool>>,
}

fn lost() -> TransactionError {
    TransactionError::ConnectionLost("remote session closed".into())
}

#[async_trait]
impl<S: RemoteSession> Executable for RemoteConnection<S> {
    async fn execute(&mut self, sql: &str, values: &[Value]) -> Result<ResultSet, ExecutionError> {
        if self
            .aborted
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Err(ExecutionError::InvalidQuery(
                "transaction requires rollback".into(),
            ));
        }
        let mut session = self
            .session
            .take()
            .ok_or_else(|| ExecutionError::ConnectionLost("remote session closed".into()))?;
        let mut result = session.0.execute(sql, values).await;
        if matches!(result, Err(ExecutionError::ConnectionLost(_))) {
            return result;
        }
        self.session = Some(session);
        if let Some(flag) = &self.aborted {
            match &mut result {
                Err(_) => flag.store(true, Ordering::Release),
                Ok(_) if flag.load(Ordering::Acquire) => {
                    return Err(ExecutionError::InvalidQuery(
                        "transaction requires rollback".into(),
                    ));
                }
                Ok(ResultSet::Rows(rows)) => {
                    let flag = flag.clone();
                    rows.add_error_handler(move || flag.store(true, Ordering::Release));
                }
                Ok(_) => {}
            }
        }
        result
    }
}

#[async_trait]
impl<S: RemoteSession> ConnectionHandle for RemoteConnection<S> {
    async fn begin_transaction(&mut self) -> Result<(), TransactionError> {
        if self.aborted.is_some() {
            return Err(TransactionError::InvalidState(
                "transaction already active".into(),
            ));
        }
        let mut session = self.session.take().ok_or_else(lost)?;
        let result = session.0.begin().await;
        if matches!(
            result,
            Err(TransactionError::ConnectionLost(_) | TransactionError::CompletionLost)
        ) {
            return result;
        }
        self.session = Some(session);
        result?;
        self.aborted = Some(Arc::new(AtomicBool::new(false)));
        Ok(())
    }

    async fn commit_transaction(&mut self) -> Result<(), TransactionError> {
        let flag = self
            .aborted
            .as_ref()
            .ok_or_else(|| TransactionError::InvalidState("no transaction".into()))?;
        if flag.load(Ordering::Acquire) {
            self.rollback_transaction().await?;
            return Err(TransactionError::InvalidState(
                "aborted transaction rolled back".into(),
            ));
        }
        self.aborted = None;
        let result = self.session.as_mut().ok_or_else(lost)?.0.commit().await;
        if result.is_err() {
            self.session = None;
        }
        result
    }

    async fn rollback_transaction(&mut self) -> Result<(), TransactionError> {
        if self.aborted.take().is_none() {
            return Err(TransactionError::InvalidState("no transaction".into()));
        }
        let result = self.session.as_mut().ok_or_else(lost)?.0.rollback().await;
        if result.is_err() {
            self.session = None;
        }
        result
    }

    fn request_rollback(&mut self) {
        if self.aborted.take().is_some()
            && let Some(session) = &mut self.session
        {
            session.0.request_rollback();
        }
    }
}
