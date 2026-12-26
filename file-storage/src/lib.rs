//! Copy-on-write paged storage with a bounded buffer pool and serial transactions.
mod buffer;
mod codec;
mod traits;

use async_trait::async_trait;
use buffer::{BufferPool, CATALOG, ROW};
pub use buffer::{BufferPoolStats, PAGE_SIZE};
use codec::{Catalog, Table};
use engine::helpers::{DataType, Value, errors::TransactionError};
use futures::lock::{Mutex, OwnedMutexGuard};
use local_engine::storage::{StorageError, StorageManager, Transaction};
use std::{
    collections::HashSet,
    fs::{OpenOptions, TryLockError},
    io,
    path::Path,
    sync::{
        Arc, Mutex as SyncMutex,
        atomic::{AtomicBool, Ordering},
    },
};

type SharedPool = Arc<SyncMutex<BufferPool>>;

#[derive(Debug, Clone, Copy)]
pub struct FileStorageOptions {
    pub buffer_pages: usize,
}
impl Default for FileStorageOptions {
    fn default() -> Self {
        Self { buffer_pages: 64 }
    }
}

#[derive(Clone)]
pub struct FileStorageManager {
    state: Arc<Mutex<State>>,
    pool: SharedPool,
}
struct State {
    catalog: Catalog,
    generation: u64,
}

pub struct FileTransaction {
    guard: OwnedMutexGuard<State>,
    catalog: Catalog,
    pool: SharedPool,
    dirty: bool,
    aborted: Arc<AtomicBool>,
}

impl FileStorageManager {
    pub fn create(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::create_with_options(path, FileStorageOptions::default())
    }
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_options(path, FileStorageOptions::default())
    }
    pub fn create_with_options(
        path: impl AsRef<Path>,
        options: FileStorageOptions,
    ) -> io::Result<Self> {
        Self::load(path.as_ref(), options, true)
    }
    pub fn open_with_options(
        path: impl AsRef<Path>,
        options: FileStorageOptions,
    ) -> io::Result<Self> {
        Self::load(path.as_ref(), options, false)
    }
    fn load(path: &Path, options: FileStorageOptions, create: bool) -> io::Result<Self> {
        if !(1..=16384).contains(&options.buffer_pages) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "buffer_pages must be between 1 and 16384",
            ));
        }
        let mut open = OpenOptions::new();
        open.read(true).write(true);
        if create {
            open.create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                open.mode(0o600);
            }
        }
        let file = open.open(path)?;
        file.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => {
                io::Error::new(io::ErrorKind::WouldBlock, "database is already open")
            }
            TryLockError::Error(e) => e,
        })?;
        let mut pool = BufferPool::new(file, options.buffer_pages)?;
        let (catalog, generation) = if create {
            let catalog = Catalog::default();
            let blob = pool.append(&codec::encode_catalog(&catalog)?, CATALOG)?;
            pool.flush()?;
            pool.publish(0, blob, 0)?;
            pool.publish(0, blob, 1)?;
            // The file's contents and its new directory entry must both persist.
            #[cfg(unix)]
            std::fs::File::open(
                path.parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new(".")),
            )?
            .sync_all()?;
            (catalog, 0)
        } else {
            // A torn publication can damage only the alternate root. Never fall
            // back from a checksum-valid root whose referenced data is corrupt.
            let left = pool.root(0);
            let right = pool.root(1);
            let (generation, blob) = match (left, right) {
                (Ok(left), Ok(right)) => {
                    if left.0.abs_diff(right.0) > 1 || (left.0 == right.0 && left.1 != right.1) {
                        return Err(buffer::corrupt("inconsistent commit roots"));
                    }
                    if left.0 >= right.0 { left } else { right }
                }
                (Ok(root), Err(e)) | (Err(e), Ok(root))
                    if matches!(
                        e.kind(),
                        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
                    ) =>
                {
                    root
                }
                (Err(e), _) | (_, Err(e)) => return Err(e),
            };
            let mut catalog = codec::decode_catalog(&pool.read(blob, CATALOG)?)?;
            for table in catalog.tables.values() {
                validate_table(table, |blob| {
                    pool.read(blob, ROW)
                        .and_then(|bytes| codec::decode_row(&bytes))
                        .map_err(storage_io)
                })
                .map_err(|e| buffer::corrupt(e.to_string()))?;
            }
            for index in catalog.indexes.values_mut() {
                let table = &catalog.tables[&index.table_id];
                index
                    .rebuild(table.rows.iter().map(|(&id, &blob)| {
                        pool.read(blob, ROW)
                            .and_then(|bytes| codec::decode_row(&bytes))
                            .map(|values| (id, values))
                            .map_err(storage_io)
                    }))
                    .map_err(|e| buffer::corrupt(e.to_string()))?;
            }
            (catalog, generation)
        };
        Ok(Self {
            state: Arc::new(Mutex::new(State {
                catalog,
                generation,
            })),
            pool: Arc::new(SyncMutex::new(pool)),
        })
    }
    pub fn buffer_pool_stats(&self) -> io::Result<BufferPoolStats> {
        self.pool
            .lock()
            .map(|pool| pool.stats())
            .map_err(|_| io::Error::other("page pool mutex poisoned"))
    }
}

#[async_trait]
impl StorageManager for FileStorageManager {
    type TableId = u64;
    type IndexId = u64;
    type RowId = u64;
    type ViewId = u64;
    type ColumnId = u64;
    type ConstraintId = u64;
    type Tx = FileTransaction;
    async fn begin_transaction(&self) -> Result<FileTransaction, TransactionError> {
        let guard = self.state.clone().lock_owned().await;
        with_pool(&self.pool, |pool| {
            if pool.poisoned {
                Err(io::Error::other("database is unusable; reopen it"))
            } else {
                Ok(())
            }
        })
        .map_err(|e| TransactionError::ConnectionLost(e.to_string()))?;
        Ok(FileTransaction {
            catalog: guard.catalog.clone(),
            guard,
            pool: self.pool.clone(),
            dirty: false,
            aborted: Arc::new(AtomicBool::new(false)),
        })
    }
}

#[async_trait]
impl Transaction<FileStorageManager> for FileTransaction {
    async fn commit(mut self) -> Result<(), TransactionError> {
        if self.aborted.load(Ordering::Acquire) {
            return Err(TransactionError::InvalidState(
                "Transaction aborted; changes discarded".into(),
            ));
        }
        self.healthy()
            .map_err(|e| TransactionError::ConnectionLost(e.to_string()))?;
        if !self.dirty {
            return Ok(());
        }
        let bytes = codec::encode_catalog(&self.catalog)
            .map_err(|e| TransactionError::Backend(e.to_string()))?;
        let generation = self
            .guard
            .generation
            .checked_add(1)
            .ok_or_else(|| TransactionError::Backend("generation overflow".into()))?;
        self.with_pool(|pool| {
            let blob = pool.append(&bytes, CATALOG)?;
            pool.flush()?;
            pool.publish(generation, blob, generation % 2)
        })
        .map_err(|e| TransactionError::Backend(e.to_string()))?;
        self.guard.catalog = std::mem::take(&mut self.catalog);
        self.guard.generation = generation;
        Ok(())
    }
    fn rollback(self) -> Result<(), TransactionError> {
        Ok(())
    }
}

fn storage_io(error: io::Error) -> StorageError {
    match error.kind() {
        io::ErrorKind::InvalidInput => StorageError::InvalidInput(error.to_string()),
        io::ErrorKind::WouldBlock => StorageError::Conflict(error.to_string()),
        _ => StorageError::Unusable(error.to_string()),
    }
}
fn with_pool<T>(
    pool: &SharedPool,
    operation: impl FnOnce(&mut BufferPool) -> io::Result<T>,
) -> Result<T, StorageError> {
    let mut pool = pool
        .lock()
        .map_err(|_| StorageError::Unusable("page pool mutex poisoned".into()))?;
    pool_operation(&mut pool, operation)
}
fn pool_operation<T>(
    pool: &mut BufferPool,
    operation: impl FnOnce(&mut BufferPool) -> io::Result<T>,
) -> Result<T, StorageError> {
    let result = operation(pool);
    if let Err(e) = &result
        && !matches!(
            e.kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::WouldBlock
        )
    {
        pool.poisoned = true;
    }
    result.map_err(storage_io)
}
// Cursors share this transaction-local flag, not the manager's poison state.
// A busy page pool aborts only its transaction; I/O failures also poison the pool.
fn transaction_pool<T>(
    pool: &SharedPool,
    aborted: &AtomicBool,
    operation: impl FnOnce(&mut BufferPool) -> io::Result<T>,
) -> Result<T, StorageError> {
    let mut pool = record_result(
        aborted,
        pool.lock()
            .map_err(|_| StorageError::Unusable("page pool mutex poisoned".into())),
    )?;
    if aborted.load(Ordering::Acquire) {
        return Err(StorageError::Unusable(
            "Transaction aborted; rollback required".into(),
        ));
    }
    // Observe and latch under the same mutex as publication: a failing cursor
    // cannot unlock the pool and let commit overtake its abort notification.
    record_result(aborted, pool_operation(&mut pool, operation))
}

fn record_result<T>(
    aborted: &AtomicBool,
    result: Result<T, StorageError>,
) -> Result<T, StorageError> {
    result.inspect_err(|error| {
        if error.aborts_transaction() {
            aborted.store(true, Ordering::Release);
        }
    })
}

fn unsupported() -> StorageError {
    StorageError::UnsupportedOperation(
        "file backend does not support views, foreign keys or checks".into(),
    )
}
fn invalid(message: impl Into<String>) -> StorageError {
    StorageError::InvalidInput(message.into())
}
fn next(id: u64) -> Result<u64, StorageError> {
    id.checked_add(1)
        .ok_or_else(|| invalid("object ID space exhausted"))
}

impl FileTransaction {
    fn with_pool<T>(
        &self,
        operation: impl FnOnce(&mut BufferPool) -> io::Result<T>,
    ) -> Result<T, StorageError> {
        transaction_pool(&self.pool, &self.aborted, operation)
    }
    fn healthy(&self) -> Result<(), StorageError> {
        self.with_pool(|pool| {
            if pool.poisoned {
                Err(io::Error::other("database is unusable; reopen it"))
            } else {
                Ok(())
            }
        })
    }
    fn table(&self, id: u64) -> Result<&Table, StorageError> {
        self.healthy()?;
        self.catalog
            .tables
            .get(&id)
            .ok_or_else(|| StorageError::NotFound(format!("table {id}")))
    }
    fn read_row(&self, blob: buffer::Blob) -> Result<Vec<Value>, StorageError> {
        self.with_pool(|pool| codec::decode_row(&pool.read(blob, ROW)?))
    }
    fn install(&mut self, table: Table) -> Result<(), StorageError> {
        validate_table(&table, |blob| self.read_row(blob))?;
        let mut indexes = self.catalog.indexes.clone();
        for index in indexes
            .values_mut()
            .filter(|index| index.table_id == table.id)
        {
            index.rebuild(
                table
                    .rows
                    .iter()
                    .map(|(&id, &blob)| self.read_row(blob).map(|row| (id, row))),
            )?;
        }
        self.catalog.indexes = indexes;
        self.catalog.tables.insert(table.id, table);
        self.dirty = true;
        Ok(())
    }
}

fn validate_row(table: &Table, row: &[Value]) -> Result<(), StorageError> {
    if row.len() != table.columns.len() {
        return Err(invalid("row width does not match the table"));
    }
    for (column, value) in table.columns.iter().zip(row) {
        if matches!(value, Value::Null) {
            if !column.nullable {
                return Err(StorageError::ConstraintViolation(format!(
                    "column {} cannot be NULL",
                    column.name
                )));
            }
            continue;
        }
        let valid = match (&column.data_type, value) {
            (DataType::Int, Value::Int(_))
            | (DataType::Boolean, Value::Boolean(_))
            | (DataType::Date, Value::Date(_))
            | (DataType::Time, Value::Time(_)) => true,
            (DataType::Float, Value::Float(f)) => f.is_finite(),
            (
                DataType::Char { length } | DataType::Varchar { max_length: length },
                Value::String(s),
            ) => s.chars().count() <= *length,
            _ => false,
        };
        if !valid {
            return Err(StorageError::ConstraintViolation(format!(
                "value incompatible with column {}",
                column.name
            )));
        }
    }
    Ok(())
}
fn validate_table(
    table: &Table,
    mut read: impl FnMut(buffer::Blob) -> Result<Vec<Value>, StorageError>,
) -> Result<(), StorageError> {
    let mut keys: Vec<HashSet<Vec<u8>>> = table.keys.iter().map(|_| HashSet::new()).collect();
    for blob in table.rows.values() {
        let row = read(*blob)?;
        validate_row(table, &row)?;
        for (key, seen) in table.keys.iter().zip(&mut keys) {
            let mut values = Vec::new();
            for id in &key.columns {
                let index = table
                    .columns
                    .iter()
                    .position(|c| c.id == *id)
                    .ok_or_else(|| invalid("unknown key column"))?;
                let mut value = row[index].clone();
                if let Value::Float(f) = &mut value
                    && *f == 0.0
                {
                    *f = 0.0;
                }
                values.push(value);
            }
            if values.iter().any(|v| matches!(v, Value::Null)) {
                if key.primary {
                    return Err(StorageError::ConstraintViolation("NULL primary key".into()));
                }
                continue;
            }
            if !seen.insert(codec::encode_row(&values).map_err(storage_io)?) {
                return Err(StorageError::ConstraintViolation(format!(
                    "duplicate key: {}",
                    key.name
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
