use std::sync::Arc;

use async_trait::async_trait;
use engine::helpers::errors::TransactionError;
use futures::lock::{Mutex, OwnedMutexGuard};
use local_engine::storage::{StorageError, StorageManager, Transaction};

use crate::serial::data::{
    BaseStorage, Commit, SerialSchema, Storage, TableId, validate_table_constraints,
};

pub struct SerialStorageManager {
    mutex: Arc<Mutex<SerialSchema>>,
}

impl SerialStorageManager {
    pub fn new() -> Self {
        SerialStorageManager {
            mutex: Arc::new(Mutex::new(SerialSchema::new())),
        }
    }
}

#[async_trait]
impl StorageManager for SerialStorageManager {
    type TableId = u64;
    type IndexId = u64;
    type RowId = u64;
    type ViewId = u64;
    type ColumnId = u64;
    type ConstraintId = u64;

    type Tx = SerialTransaction;

    async fn begin_transaction(&self) -> Result<Self::Tx, TransactionError> {
        let guard = self.mutex.clone().lock_owned().await;
        Ok(SerialTransaction::new(guard))
    }
}

pub struct SerialTransaction {
    pub(super) guard: OwnedMutexGuard<SerialSchema>,
    pub(super) head: Arc<dyn Storage>,
}

impl SerialTransaction {
    pub(super) fn new(guard: OwnedMutexGuard<SerialSchema>) -> Self {
        let base: Arc<dyn Storage> = Arc::new(BaseStorage::new(guard.clone()));
        Self { guard, head: base }
    }

    /// Runs `mutate` on a fresh `Commit` layered on `self.head`, validates `table_id`,
    /// and promotes the new `Commit` to `self.head` only if validation succeeds.
    pub(super) fn try_commit<T>(
        &mut self,
        table_id: TableId,
        mutate: impl FnOnce(&mut Commit) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let mut next = Commit::new(self.head.clone());
        let result = mutate(&mut next)?;
        validate_table_constraints(&next, table_id)?;
        self.head = Arc::new(next);
        Ok(result)
    }
}

#[async_trait]
impl Transaction<SerialStorageManager> for SerialTransaction {
    async fn commit(mut self) -> Result<(), TransactionError> {
        self.head.apply_to(&mut self.guard);
        Ok(())
    }

    fn rollback(self) -> Result<(), TransactionError> {
        // Dropping `self` discards `head` and releases `guard` without mutating the base schema.
        Ok(())
    }
}

mod catalog;
mod data;
mod rows;
mod schema;
