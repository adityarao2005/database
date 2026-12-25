use super::*;
use buffer::{Blob, ROW};
use futures::{StreamExt, executor::block_on};
use local_engine::storage::{
    catalog::CatalogRead,
    rows::{RowRead, RowWrite},
    schema::{
        ColumnSpec, CreateTable, SchemaWrite,
        constraints::{ConstraintKind, CreateConstraint},
    },
};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(std::path::PathBuf);
impl Temp {
    fn new() -> Self {
        loop {
            let path = std::env::temp_dir().join(format!(
                "database-file-unit-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("{e}"),
            }
        }
    }
    fn file(&self) -> std::path::PathBuf {
        self.0.join("data.db")
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn definition() -> CreateTable {
    CreateTable {
        name: "t".into(),
        columns: vec![ColumnSpec {
            name: "id".into(),
            data_type: DataType::Int,
            is_nullable: false,
        }],
    }
}

#[test]
fn test_pool_pin_exhaustion_dirty_eviction_and_cache_hits() {
    let dir = Temp::new();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(dir.file())
        .unwrap();
    let mut pool = BufferPool::new(file, 1).unwrap();
    let a = pool.append(b"a", ROW).unwrap();
    let pin = pool.pin(a.head).unwrap();
    assert_eq!(pool.stats().pinned_pages, 1);
    assert_eq!(
        pool.append(b"b", ROW).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(pin[32], b'a');
    drop(pin);
    let b = pool.append(b"b", ROW).unwrap();
    assert_eq!(pool.stats().resident_pages, 1);
    assert!(pool.stats().disk_writes >= 1);
    assert_eq!(pool.read(a, ROW).unwrap(), b"a");
    let before = pool.stats();
    assert_eq!(pool.read(a, ROW).unwrap(), b"a");
    assert!(pool.stats().hits > before.hits);
    assert_eq!(pool.read(b, ROW).unwrap(), b"b");
    let large = vec![42; PAGE_SIZE * 5];
    let blob = pool.append(&large, ROW).unwrap();
    assert_eq!(pool.read(blob, ROW).unwrap(), large);
    assert_eq!(pool.stats().resident_pages, 1);
    assert_eq!(pool.stats().pinned_pages, 0);
    pool.flush().unwrap();
    assert_eq!(pool.stats().dirty_pages, 0);
}

#[test]
fn test_pool_checks_page_identity_chain_and_kind() {
    let dir = Temp::new();
    let manager = FileStorageManager::create(dir.file()).unwrap();
    let mut pool = manager.pool.lock().unwrap();
    let blob = pool.append(b"abc", ROW).unwrap();
    assert!(pool.read(Blob { len: 2, ..blob }, ROW).is_err());
    assert!(pool.poisoned);
}

#[test]
fn test_batch_constraints_preserve_transaction_and_ids_across_reopen() {
    block_on(async {
        let dir = Temp::new();
        let manager = FileStorageManager::create_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 1 },
        )
        .unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        let table = tx.create_table(definition()).await.unwrap();
        let key = tx
            .create_constraint(
                table,
                CreateConstraint {
                    name: "pk".into(),
                    kind: ConstraintKind::PrimaryKey { columns: vec![1] },
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            tx.insert(table, &[&[Value::Int(1)], &[Value::Int(1)]])
                .await,
            Err(StorageError::ConstraintViolation(_))
        ));
        assert_eq!(
            tx.insert(table, &[&[Value::Int(1)], &[Value::Int(2)]])
                .await
                .unwrap(),
            [1, 2]
        );
        assert!(matches!(
            tx.update(table, &[(2, &[Value::Int(1)])]).await,
            Err(StorageError::ConstraintViolation(_))
        ));
        assert!(matches!(
            tx.delete(table, &[1, 99]).await,
            Err(StorageError::NotFound(_))
        ));
        tx.commit().await.unwrap();
        drop(manager);
        let manager = FileStorageManager::open(dir.file()).unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        let metadata = tx.get_table(table).await.unwrap().unwrap();
        assert_eq!(metadata.columns[0].id, 1);
        assert_eq!(metadata.constraints[0].id, key);
        let data: Vec<_> = tx.scan(table).await.unwrap().collect().await;
        assert_eq!(data.len(), 2);
        assert_eq!(data[0].as_ref().unwrap().row_id, 1);
        tx.drop_constraint(table, key).await.unwrap();
        let next_key = tx
            .create_constraint(
                table,
                CreateConstraint {
                    name: "unique".into(),
                    kind: ConstraintKind::Unique { columns: vec![1] },
                },
            )
            .await
            .unwrap();
        assert!(next_key > key);
        tx.drop_table(table).await.unwrap();
        assert!(tx.create_table(definition()).await.unwrap() > table);
        tx.rollback().unwrap();
    });
}

#[test]
fn test_failed_commit_poisoning_and_uncertain_publication() {
    block_on(async {
        for fault in [1, 2, 3] {
            let dir = Temp::new();
            let manager = FileStorageManager::create(dir.file()).unwrap();
            let mut tx = manager.begin_transaction().await.unwrap();
            let id = tx.create_table(definition()).await.unwrap();
            tx.insert(id, &[&[Value::Int(1)]]).await.unwrap();
            manager.pool.lock().unwrap().fault = fault;
            assert!(tx.commit().await.is_err());
            assert!(manager.begin_transaction().await.is_err());
            drop(manager);
            let manager = FileStorageManager::open(dir.file()).unwrap();
            let tx = manager.begin_transaction().await.unwrap();
            let exists = tx.resolve_relation("t").await.unwrap().is_some();
            // Before publication the old root remains authoritative. A failure
            // after writing the root must not be reported as a successful commit.
            assert_eq!(exists, fault == 3);
            tx.rollback().unwrap();
        }
    });
}

#[test]
fn test_defensive_decoding_rejects_counts_tags_and_trailing_bytes() {
    assert!(codec::decode_row(&u64::MAX.to_le_bytes()).is_err());
    assert!(codec::decode_row(&[1, 0, 0, 0, 0, 0, 0, 0, 255]).is_err());
    let mut bytes = codec::encode_row(&[Value::Int(3)]).unwrap();
    bytes.push(0);
    assert!(codec::decode_row(&bytes).is_err());
    let mut bytes = codec::encode_catalog(&Catalog::default()).unwrap();
    bytes.push(0);
    assert!(codec::decode_catalog(&bytes).is_err());
}

#[test]
fn test_lru_evicts_cold_page_and_respects_hot_pin() {
    let dir = Temp::new();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(dir.file())
        .unwrap();
    let mut pool = BufferPool::new(file, 2).unwrap();
    let a = pool.append(b"a", ROW).unwrap();
    let b = pool.append(b"b", ROW).unwrap();
    let pin = pool.pin(a.head).unwrap();
    let c = pool.append(b"c", ROW).unwrap();
    assert_eq!(pool.stats().evictions, 1);
    assert_eq!(pool.stats().pinned_pages, 1);
    drop(pin);
    let before = pool.stats();
    assert_eq!(pool.read(a, ROW).unwrap(), b"a");
    assert_eq!(pool.stats().hits, before.hits + 1);
    assert_eq!(pool.read(b, ROW).unwrap(), b"b");
    assert_eq!(pool.stats().misses, before.misses + 1);
    assert_eq!(pool.read(c, ROW).unwrap(), b"c");
    assert_eq!(pool.stats().resident_pages, 2);
}

#[test]
fn test_dropped_storage_transaction_discards_spilled_private_pages() {
    block_on(async {
        let dir = Temp::new();
        let manager = FileStorageManager::create_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 1 },
        )
        .unwrap();
        {
            let mut tx = manager.begin_transaction().await.unwrap();
            let id = tx.create_table(definition()).await.unwrap();
            let batch: Vec<Vec<Value>> = (0..40).map(|n| vec![Value::Int(n)]).collect();
            let refs: Vec<_> = batch.iter().map(Vec::as_slice).collect();
            tx.insert(id, &refs).await.unwrap();
            assert!(manager.buffer_pool_stats().unwrap().disk_writes > 1);
        }
        let tx = manager.begin_transaction().await.unwrap();
        assert!(tx.resolve_relation("t").await.unwrap().is_none());
        tx.commit().await.unwrap();
        drop(manager);
        let manager = FileStorageManager::open(dir.file()).unwrap();
        let tx = manager.begin_transaction().await.unwrap();
        assert!(tx.resolve_relation("t").await.unwrap().is_none());
        tx.rollback().unwrap();
    });
}
