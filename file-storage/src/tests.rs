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
#[cfg(unix)]
fn test_last_pool_owner_releases_lock_even_with_inherited_descriptor() {
    let dir = Temp::new();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(dir.file())
        .unwrap();
    file.try_lock().unwrap();
    // Model the duplicate a concurrently spawned child holds until exec.
    let inherited = file.try_clone().unwrap();
    let pool = BufferPool::new(file, 1).unwrap();
    let next = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.file())
        .unwrap();
    assert!(matches!(next.try_lock(), Err(TryLockError::WouldBlock)));
    drop(pool);
    next.try_lock().unwrap();
    drop(inherited);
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

// This child exits inside commit without running transaction or pool destructors.
#[test]
fn test_crash_publication_child() {
    let Ok(path) = std::env::var("DATABASE_CRASH_TEST_PATH") else {
        return;
    };
    let fault: u8 = std::env::var("DATABASE_CRASH_TEST_POINT")
        .unwrap()
        .parse()
        .unwrap();
    block_on(async {
        let manager = FileStorageManager::open(path).unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        tx.insert(1, &[&[Value::Int(2)]]).await.unwrap();
        manager.pool.lock().unwrap().fault = fault;
        tx.commit().await.unwrap();
        panic!("crash hook was not reached");
    });
}

#[test]
fn test_recover_interrupted_commits_and_continue_writing() {
    for fault in [4, 5, 6, 7, 8] {
        let dir = Temp::new();
        block_on(async {
            let manager = FileStorageManager::create(dir.file()).unwrap();
            let mut tx = manager.begin_transaction().await.unwrap();
            let id = tx.create_table(definition()).await.unwrap();
            tx.insert(id, &[&[Value::Int(1)]]).await.unwrap();
            tx.commit().await.unwrap();
        });
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::test_crash_publication_child"])
            .env("DATABASE_CRASH_TEST_PATH", dir.file())
            .env("DATABASE_CRASH_TEST_POINT", fault.to_string())
            .output()
            .unwrap();
        assert_eq!(
            status.status.code(),
            Some(88),
            "fault {fault}: {}",
            String::from_utf8_lossy(&status.stderr)
        );
        let before = std::fs::read(dir.file()).unwrap();
        block_on(async {
            let manager = FileStorageManager::open(dir.file()).unwrap();
            assert_eq!(
                std::fs::read(dir.file()).unwrap(),
                before,
                "open must not rewrite recovered files"
            );
            let mut tx = manager.begin_transaction().await.unwrap();
            let rows = tx
                .scan(1)
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let values: Vec<_> = rows.into_iter().map(|row| row.values).collect();
            assert_eq!(values[0], vec![Value::Int(1)]);
            match fault {
                4 | 5 | 8 => assert_eq!(values.len(), 1),
                7 => assert_eq!(values, vec![vec![Value::Int(1)], vec![Value::Int(2)]]),
                _ => assert!(values.len() == 1 || values.len() == 2),
            }
            tx.insert(1, &[&[Value::Int(3)]]).await.unwrap();
            tx.commit().await.unwrap();
            drop(manager);
            let manager = FileStorageManager::open(dir.file()).unwrap();
            let tx = manager.begin_transaction().await.unwrap();
            let rows = tx.scan(1).await.unwrap().collect::<Vec<_>>().await;
            assert_eq!(
                rows.last().unwrap().as_ref().unwrap().values,
                vec![Value::Int(3)]
            );
            tx.rollback().unwrap();
        });
    }
}

#[test]
fn test_legacy_catalog_without_index_extension() {
    // The original empty catalog contains only last_table and table_count.
    let catalog = codec::decode_catalog(&[0; 16]).unwrap();
    assert!(catalog.indexes.is_empty());
    assert_eq!(catalog.last_index, 0);
}

#[test]
fn test_invalid_persisted_index_definition_is_rejected() {
    use local_engine::storage::schema::{CreateIndex, IndexAccess};
    block_on(async {
        let dir = Temp::new();
        let manager = FileStorageManager::create(dir.file()).unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        let table_id = tx.create_table(definition()).await.unwrap();
        let id = tx
            .create_index(CreateIndex {
                table_id,
                name: "ix".into(),
                columns: vec![1],
                is_unique: false,
                access: IndexAccess::Ordered,
            })
            .await
            .unwrap();
        let mut catalog = tx.catalog.clone();
        catalog.indexes.get_mut(&id).unwrap().columns = vec![99];
        assert!(codec::decode_catalog(&codec::encode_catalog(&catalog).unwrap()).is_err());
        tx.rollback().unwrap();
    });
}

#[test]
fn test_busy_write_aborts_transaction_and_discards_all_pending_work() {
    block_on(async {
        for finish in ["commit", "rollback", "drop"] {
            let dir = Temp::new();
            let manager = FileStorageManager::create_with_options(
                dir.file(),
                FileStorageOptions { buffer_pages: 1 },
            )
            .unwrap();
            let mut tx = manager.begin_transaction().await.unwrap();
            let id = tx.create_table(definition()).await.unwrap();
            tx.commit().await.unwrap();

            let mut tx = manager.begin_transaction().await.unwrap();
            tx.insert(id, &[&[Value::Int(1)]]).await.unwrap();
            let mut cursor = tx.scan(id).await.unwrap();
            let blob = tx.catalog.tables[&id].rows[&1];
            let pin = manager.pool.lock().unwrap().pin(blob.head).unwrap();
            assert!(matches!(
                tx.insert(id, &[&[Value::Int(2)]]).await,
                Err(StorageError::Conflict(_))
            ));
            drop(pin);
            assert!(!manager.pool.lock().unwrap().poisoned);
            assert!(matches!(
                tx.get_table(id).await,
                Err(StorageError::Unusable(_))
            ));
            assert!(matches!(
                tx.insert(id, &[]).await,
                Err(StorageError::Unusable(_))
            ));
            assert!(matches!(tx.scan(id).await, Err(StorageError::Unusable(_))));
            assert!(matches!(
                cursor.next().await,
                Some(Err(StorageError::Unusable(_)))
            ));
            assert!(cursor.next().await.is_none());
            drop(cursor);
            match finish {
                "commit" => assert!(matches!(
                    tx.commit().await,
                    Err(TransactionError::InvalidState(_))
                )),
                "rollback" => tx.rollback().unwrap(),
                _ => drop(tx),
            }
            // A transaction-local busy error must not poison the whole manager.
            let mut tx = manager.begin_transaction().await.unwrap();
            assert!(tx.scan(id).await.unwrap().next().await.is_none());
            tx.insert(id, &[&[Value::Int(3)]]).await.unwrap();
            tx.commit().await.unwrap();
            drop(manager);
            let manager = FileStorageManager::open(dir.file()).unwrap();
            let tx = manager.begin_transaction().await.unwrap();
            let rows = tx.scan(id).await.unwrap().collect::<Vec<_>>().await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].as_ref().unwrap().values, vec![Value::Int(3)]);
        }
    });
}

#[test]
fn test_busy_scan_and_index_cursor_abort_the_originating_transaction() {
    use local_engine::storage::{
        rows::IndexSearch,
        schema::{CreateIndex, IndexAccess},
    };
    block_on(async {
        for indexed in [false, true] {
            let dir = Temp::new();
            let manager = FileStorageManager::create_with_options(
                dir.file(),
                FileStorageOptions { buffer_pages: 1 },
            )
            .unwrap();
            let mut tx = manager.begin_transaction().await.unwrap();
            let id = tx.create_table(definition()).await.unwrap();
            tx.insert(id, &[&[Value::Int(1)], &[Value::Int(2)]])
                .await
                .unwrap();
            let ix = tx
                .create_index(CreateIndex {
                    table_id: id,
                    name: "ix".into(),
                    columns: vec![1],
                    is_unique: true,
                    access: IndexAccess::Ordered,
                })
                .await
                .unwrap();
            tx.commit().await.unwrap();

            let mut tx = manager.begin_transaction().await.unwrap();
            tx.insert(id, &[&[Value::Int(3)]]).await.unwrap();
            let mut rows = if indexed {
                tx.lookup(
                    ix,
                    IndexSearch::Exact {
                        key: vec![Value::Int(1)],
                    },
                )
                .await
                .unwrap()
            } else {
                tx.scan(id).await.unwrap()
            };
            let blob = tx.catalog.tables[&id].rows[&2];
            let pin = manager.pool.lock().unwrap().pin(blob.head).unwrap();
            assert!(matches!(
                rows.next().await,
                Some(Err(StorageError::Conflict(_)))
            ));
            drop(pin);
            assert!(rows.next().await.is_none());
            assert!(matches!(
                tx.resolve_relation("t").await,
                Err(StorageError::Unusable(_))
            ));
            assert!(matches!(
                tx.commit().await,
                Err(TransactionError::InvalidState(_))
            ));
            drop(rows);
            let tx = manager.begin_transaction().await.unwrap();
            let rows = tx.scan(id).await.unwrap().collect::<Vec<_>>().await;
            assert_eq!(rows.len(), 2);
            tx.rollback().unwrap();
        }
    });
}

#[test]
fn test_constraint_validation_preserves_fatal_conflict_category() {
    block_on(async {
        let dir = Temp::new();
        let manager = FileStorageManager::create_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 1 },
        )
        .unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        let id = tx.create_table(definition()).await.unwrap();
        tx.insert(id, &[&[Value::Int(1)], &[Value::Int(2)]])
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        let blob = tx.catalog.tables[&id].rows[&2];
        let pin = manager.pool.lock().unwrap().pin(blob.head).unwrap();
        assert!(matches!(
            tx.create_constraint(
                id,
                CreateConstraint {
                    name: "pk".into(),
                    kind: ConstraintKind::PrimaryKey { columns: vec![1] }
                }
            )
            .await,
            Err(StorageError::Conflict(_))
        ));
        drop(pin);
        tx.rollback().unwrap();
        let tx = manager.begin_transaction().await.unwrap();
        assert!(
            tx.get_table(id)
                .await
                .unwrap()
                .unwrap()
                .constraints
                .is_empty()
        );
        tx.rollback().unwrap();
    });
}

#[test]
fn test_write_io_failure_aborts_transaction_and_poisons_manager() {
    block_on(async {
        let dir = Temp::new();
        let manager = FileStorageManager::create_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 1 },
        )
        .unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        let id = tx.create_table(definition()).await.unwrap();
        tx.commit().await.unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        manager.pool.lock().unwrap().fault = 1;
        assert!(matches!(
            tx.insert(id, &[&[Value::Int(1)], &[Value::Int(2)]]).await,
            Err(StorageError::Unusable(_))
        ));
        assert!(matches!(
            tx.get_table(id).await,
            Err(StorageError::Unusable(_))
        ));
        tx.rollback().unwrap();
        assert!(manager.begin_transaction().await.is_err());
        drop(manager);
        let manager = FileStorageManager::open(dir.file()).unwrap();
        let tx = manager.begin_transaction().await.unwrap();
        assert!(tx.scan(id).await.unwrap().next().await.is_none());
        tx.rollback().unwrap();
    });
}

#[test]
fn test_old_cursor_failure_does_not_abort_a_later_transaction() {
    block_on(async {
        let dir = Temp::new();
        let manager = FileStorageManager::create_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 1 },
        )
        .unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        let id = tx.create_table(definition()).await.unwrap();
        tx.insert(id, &[&[Value::Int(1)], &[Value::Int(2)]])
            .await
            .unwrap();
        let mut old = tx.scan(id).await.unwrap();
        tx.commit().await.unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        tx.insert(id, &[&[Value::Int(3)]]).await.unwrap();
        let blob = tx.catalog.tables[&id].rows[&2];
        let pin = manager.pool.lock().unwrap().pin(blob.head).unwrap();
        assert!(matches!(
            old.next().await,
            Some(Err(StorageError::Conflict(_)))
        ));
        drop(pin);
        assert!(old.next().await.is_none());
        assert!(tx.get_table(id).await.unwrap().is_some());
        tx.insert(id, &[&[Value::Int(4)]]).await.unwrap();
        tx.commit().await.unwrap();
        let tx = manager.begin_transaction().await.unwrap();
        assert_eq!(
            tx.scan(id).await.unwrap().collect::<Vec<_>>().await.len(),
            4
        );
        tx.rollback().unwrap();
    });
}

#[test]
fn test_public_file_commit_failure_releases_exclusion_and_invalidates_session() {
    use engine::{
        Client,
        connection::Executable,
        helpers::{ResultSet, errors::ExecutionError},
    };
    use futures::FutureExt;
    use local_engine::LocalEngine;
    block_on(async {
        for fault in [1, 2, 3] {
            let dir = Temp::new();
            let manager = FileStorageManager::create(dir.file()).unwrap();
            let client = Client::new(LocalEngine::new(manager.clone()));
            let mut connection = client.connect().await.unwrap();
            connection
                .execute("CREATE TABLE t (id INT PRIMARY KEY)", &[])
                .await
                .unwrap();
            let mut tx = connection.begin_transaction().await.unwrap();
            tx.execute("INSERT INTO t VALUES (1)", &[]).await.unwrap();
            manager.pool.lock().unwrap().fault = fault;
            assert!(matches!(
                tx.commit().await,
                Err(TransactionError::Backend(_))
            ));
            assert!(matches!(
                connection.execute("SELECT 1", &[]).await,
                Err(ExecutionError::ConnectionLost(_))
            ));
            assert!(matches!(
                connection.begin_transaction().await,
                Err(TransactionError::InvalidState(_))
            ));
            // It must return a poison error now, rather than wait on a leaked guard.
            assert!(matches!(
                manager.begin_transaction().now_or_never(),
                Some(Err(TransactionError::ConnectionLost(_)))
            ));
            drop(connection);
            drop(client);
            drop(manager);
            let client = Client::new(LocalEngine::new(
                FileStorageManager::open(dir.file()).unwrap(),
            ));
            let mut connection = client.connect().await.unwrap();
            let ResultSet::Rows(rows) = connection.execute("SELECT id FROM t", &[]).await.unwrap()
            else {
                panic!()
            };
            let rows = rows
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(
                rows,
                if fault == 3 {
                    vec![vec![Value::Int(1)]]
                } else {
                    vec![]
                }
            );
        }
    });
}

#[path = "recovery_tests.rs"]
mod recovery;
