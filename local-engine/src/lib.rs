pub mod catalog;
mod execution;
pub mod query;
pub mod storage;

use async_trait::async_trait;
use engine::{
    connection::{Connection, ConnectionHandle, Executable},
    engine::Engine,
    helpers::{
        ResultSet, Value,
        errors::{ConnectionError, ExecutionError, TransactionError},
    },
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use crate::storage::{StorageManager, Transaction};
pub use execution::limits::ExecutionLimits;
use execution::limits::TempBudget;

pub struct LocalEngine<SM: StorageManager> {
    storage_manager: SM,
    budget: Option<Arc<TempBudget>>,
}

impl<SM: StorageManager> LocalEngine<SM> {
    /// Create an embedded engine without temporary file quotas.
    pub fn new(storage_manager: SM) -> Self {
        Self {
            storage_manager,
            budget: None,
        }
    }

    /// Share a temporary file budget across all sessions and owned results.
    /// Limit failures during production return [`ExecutionError::ResourceExhausted`]
    /// before autocommit and abort an explicit transaction.
    pub fn with_limits(storage_manager: SM, limits: ExecutionLimits) -> Self {
        Self {
            storage_manager,
            budget: Some(Arc::new(TempBudget::new(limits))),
        }
    }
}

#[async_trait]
impl<SM: StorageManager> Engine for LocalEngine<SM> {
    #[doc = " A backend session handle which may itself borrow engine state."]
    type Handle<'engine>
        = LocalConnectionHandle<'engine, SM>
    where
        Self: 'engine;

    #[doc = " Opens a connection tied to this engine\'s lifetime."]
    #[doc = ""]
    #[doc = " Implementors construct the wrapper with `Connection::new(handle, self)`."]
    #[doc = " The lifetime constraint also applies to handles which own all their state."]
    #[doc = ""]
    #[doc = " # Errors"]
    #[doc = " Returns an error if the session cannot be established."]
    #[allow(clippy::type_complexity, clippy::type_repetition_in_bounds)]
    async fn connect<'engine>(
        &'engine self,
    ) -> Result<Connection<'engine, Self::Handle<'engine>>, ConnectionError> {
        let handle = LocalConnectionHandle::new(self);
        Ok(Connection::new(handle, self))
    }
}

enum TransactionState<T> {
    Idle,
    Active(T),
    Aborted(T),
    Unusable,
}

/// A cancelled statement rolls back its implicit transaction or leaves its
/// explicit transaction aborted. The provider owns cancellation-safe cleanup
/// when an in-flight begin/commit future is dropped.
struct StatementTransaction<'a, SM: StorageManager> {
    state: &'a mut TransactionState<SM::Tx>,
    tx: Option<SM::Tx>,
    implicit: bool,
}

impl<SM: StorageManager> Drop for StatementTransaction<'_, SM> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            if self.implicit {
                *self.state = if tx.rollback().is_ok() {
                    TransactionState::Idle
                } else {
                    TransactionState::Unusable
                };
            } else {
                *self.state = TransactionState::Aborted(tx);
            }
        }
    }
}

fn transaction_error(error: TransactionError) -> ExecutionError {
    match error {
        TransactionError::ConnectionLost(m) => ExecutionError::ConnectionLost(m),
        _ => ExecutionError::Backend(error.to_string()),
    }
}

pub struct LocalConnectionHandle<'engine, SM: StorageManager> {
    engine: &'engine LocalEngine<SM>,
    current_transaction: TransactionState<SM::Tx>,
    stream_failure: Arc<AtomicBool>,
}

impl<'engine, SM: StorageManager> LocalConnectionHandle<'engine, SM> {
    /// Creates a new `LocalConnectionHandle` with the given engine.
    fn new(engine: &'engine LocalEngine<SM>) -> Self {
        Self {
            engine,
            current_transaction: TransactionState::Idle,
            stream_failure: Arc::new(AtomicBool::new(false)),
        }
    }

    fn observe_stream_failure(&mut self) {
        if self.stream_failure.swap(false, Ordering::AcqRel) {
            let state =
                std::mem::replace(&mut self.current_transaction, TransactionState::Unusable);
            self.current_transaction = match state {
                TransactionState::Active(tx) => TransactionState::Aborted(tx),
                state => state,
            };
        }
    }

    // Local storage releases its transaction in one synchronous call, including
    // on guard drop. Keep the session unusable if the provider fails cleanup.
    fn rollback_now(&mut self) -> Result<(), TransactionError> {
        self.observe_stream_failure();
        let state = std::mem::replace(&mut self.current_transaction, TransactionState::Unusable);
        match state {
            TransactionState::Active(tx) | TransactionState::Aborted(tx) => {
                tx.rollback()?;
                self.current_transaction = TransactionState::Idle;
                Ok(())
            }
            other => {
                self.current_transaction = other;
                Err(TransactionError::InvalidState(
                    "Not in a transaction".into(),
                ))
            }
        }
    }
}

#[async_trait]
impl<'engine, SM: StorageManager> ConnectionHandle for LocalConnectionHandle<'engine, SM> {
    async fn begin_transaction(&mut self) -> Result<(), TransactionError> {
        self.observe_stream_failure();
        match self.current_transaction {
            TransactionState::Idle => {
                self.current_transaction = TransactionState::Unusable;
                match self.engine.storage_manager.begin_transaction().await {
                    Ok(tx) => {
                        self.stream_failure = Arc::new(AtomicBool::new(false));
                        self.current_transaction = TransactionState::Active(tx);
                        Ok(())
                    }
                    Err(error) => {
                        self.current_transaction = TransactionState::Idle;
                        Err(error)
                    }
                }
            }
            TransactionState::Active(_) => Err(TransactionError::InvalidState(String::from(
                "Already in transaction",
            ))),
            TransactionState::Unusable => Err(TransactionError::InvalidState(String::from(
                "Transaction is unusable",
            ))),
            TransactionState::Aborted(_) => Err(TransactionError::InvalidState(String::from(
                "Transaction has been aborted and must be rolled back",
            ))),
        }
    }

    async fn commit_transaction(&mut self) -> Result<(), TransactionError> {
        self.observe_stream_failure();
        if matches!(self.current_transaction, TransactionState::Aborted(_)) {
            // Public commit consumes its guard, so rejected commits must also
            // clean up the aborted transaction before the session can be reused.
            self.rollback_now()?;
            return Err(TransactionError::InvalidState(
                "Transaction has been aborted; changes rolled back".into(),
            ));
        }
        if !matches!(self.current_transaction, TransactionState::Active(_)) {
            return Err(TransactionError::InvalidState(String::from(
                "Not in a transaction",
            )));
        }

        if let TransactionState::Active(tx) =
            std::mem::replace(&mut self.current_transaction, TransactionState::Unusable)
        {
            tx.commit().await?;
            self.current_transaction = TransactionState::Idle;
            Ok(())
        } else {
            Err(TransactionError::InvalidState(String::from(
                "Not in a transaction",
            )))
        }
    }

    async fn rollback_transaction(&mut self) -> Result<(), TransactionError> {
        self.rollback_now()
    }

    fn request_rollback(&mut self) {
        let _ = self.rollback_now();
    }
}

#[async_trait]
impl<'engine, SM: StorageManager> Executable for LocalConnectionHandle<'engine, SM> {
    async fn execute(
        &mut self,
        query: &str,
        values: &[Value],
    ) -> Result<ResultSet, ExecutionError> {
        self.observe_stream_failure();
        let implicit = match self.current_transaction {
            TransactionState::Idle => true,
            TransactionState::Active(_) => false,
            TransactionState::Aborted(_) => {
                return Err(ExecutionError::InvalidQuery(
                    "Transaction has been aborted and must be rolled back".into(),
                ));
            }
            TransactionState::Unusable => {
                return Err(ExecutionError::ConnectionLost(
                    "Connection is unusable".into(),
                ));
            }
        };
        if implicit {
            self.begin_transaction().await.map_err(transaction_error)?;
        }
        let TransactionState::Active(tx) =
            std::mem::replace(&mut self.current_transaction, TransactionState::Unusable)
        else {
            return Err(ExecutionError::ConnectionLost(
                "No usable transaction".into(),
            ));
        };
        let stream_failure = self.stream_failure.clone();
        let mut guard = StatementTransaction::<SM> {
            state: &mut self.current_transaction,
            tx: Some(tx),
            implicit,
        };
        let mut result = execution::execute::<SM>(
            guard.tx.as_mut().expect("statement owns its transaction"),
            query,
            values,
            self.engine.budget.as_ref(),
        )
        .await?
        .into_result()?;
        if !implicit {
            if stream_failure.load(Ordering::Acquire) {
                return Err(ExecutionError::InvalidQuery(
                    "Transaction aborted by result delivery failure".into(),
                ));
            }
            if let ResultSet::Rows(rows) = &mut result {
                rows.add_error_handler(move || {
                    stream_failure.store(true, Ordering::Release);
                });
            }
        }
        let tx = guard.tx.take().expect("statement owns its transaction");
        if implicit {
            tx.commit().await.map_err(transaction_error)?;
            *guard.state = TransactionState::Idle;
        } else {
            *guard.state = TransactionState::Active(tx);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
