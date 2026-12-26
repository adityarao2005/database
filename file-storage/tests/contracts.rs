#[path = "../../engine/tests/common/sql.rs"]
mod sql;

use engine::{
    Client,
    connection::Executable,
    helpers::{Value, errors::ExecutionError},
};
use file_storage::{FileStorageManager, FileStorageOptions, PAGE_SIZE};
use futures::{StreamExt, executor::block_on};
use in_memory_storage::serial::SerialStorageManager;
use local_engine::{
    LocalEngine,
    storage::{
        StorageManager, Transaction,
        catalog::{CatalogRead, RelationId},
        rows::RowRead,
    },
};
use sql::{count, cursor, rows};
use std::{
    io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        loop {
            let path = std::env::temp_dir().join(format!(
                "database-file-integration-{}-{}",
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
    fn file(&self) -> PathBuf {
        self.0.join("data.db")
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn sql_contract<SM: StorageManager>(storage: SM) -> Vec<Vec<Value>> {
    sql::sql_contract(&Client::new(LocalEngine::new(storage))).await
}

#[test]
fn test_shared_memory_file_sql_contract_and_bounded_pool() {
    block_on(async {
        let expected = sql_contract(SerialStorageManager::new()).await;
        let dir = Temp::new();
        let manager = FileStorageManager::create_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 1 },
        )
        .unwrap();
        assert_eq!(sql_contract(manager.clone()).await, expected);
        let stats = manager.buffer_pool_stats().unwrap();
        assert_eq!(stats.capacity, 1);
        assert_eq!(stats.resident_pages, 1);
        assert_eq!(stats.pinned_pages, 0);
        assert!(stats.evictions > 0 && stats.disk_reads > 0 && stats.disk_writes > 0);
        drop(manager);
        let manager = FileStorageManager::open_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 1 },
        )
        .unwrap();
        let client = Client::new(LocalEngine::new(manager));
        let mut conn = client.connect().await.unwrap();
        assert_eq!(
            rows(&mut conn, "SELECT id, score FROM users ORDER BY id", &[]).await,
            expected
        );
        assert_eq!(
            rows(&mut conn, "SELECT label FROM users WHERE id = 11", &[]).await,
            vec![vec![Value::String("Ada".into())]]
        );
        assert_eq!(
            rows(&mut conn, "SELECT code FROM scalar", &[]).await,
            vec![vec![Value::String("é日".into())]]
        );
        assert!(conn.execute("SELECT * FROM disposable", &[]).await.is_err());
    });
}

#[test]
fn test_large_directory_and_external_sort_with_two_frames() {
    block_on(async {
        let dir = Temp::new();
        let storage = FileStorageManager::create_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 2 },
        )
        .unwrap();
        let client = Client::new(LocalEngine::new(storage.clone()));
        let mut conn = client.connect().await.unwrap();
        conn.execute("CREATE TABLE t (id INT)", &[]).await.unwrap();
        let values = (0..513)
            .rev()
            .map(|n| format!("({n})"))
            .collect::<Vec<_>>()
            .join(",");
        count(&mut conn, &format!("INSERT INTO t VALUES {values}"), &[]).await;
        let snapshot = cursor(&mut conn, "SELECT id FROM t ORDER BY id", &[]).await;
        count(&mut conn, "DELETE FROM t WHERE id < 10", &[]).await;
        let result = snapshot.collect::<Vec<_>>().await;
        assert_eq!(result.len(), 513);
        assert_eq!(
            result.first().unwrap().as_ref().unwrap(),
            &vec![Value::Int(0)]
        );
        assert_eq!(
            result.last().unwrap().as_ref().unwrap(),
            &vec![Value::Int(512)]
        );
        assert!(storage.buffer_pool_stats().unwrap().resident_pages <= 2);
        drop(conn);
        drop(client);
        drop(storage);
        let client = Client::new(LocalEngine::new(
            FileStorageManager::open(dir.file()).unwrap(),
        ));
        let mut conn = client.connect().await.unwrap();
        assert_eq!(
            rows(&mut conn, "SELECT * FROM t ORDER BY id LIMIT 1", &[]).await,
            vec![vec![Value::Int(10)]]
        );
    });
}

fn worker(path: &Path, mode: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "subprocess_worker", "--nocapture"])
        .env("DATABASE_FILE_WORKER_PATH", path)
        .env("DATABASE_FILE_WORKER_MODE", mode)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "worker {mode}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn subprocess_worker() {
    let Some(path) = std::env::var_os("DATABASE_FILE_WORKER_PATH") else {
        return;
    };
    let mode = std::env::var("DATABASE_FILE_WORKER_MODE").unwrap();
    if mode == "locked" {
        assert!(
            matches!(FileStorageManager::open(path), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
        );
        return;
    }
    block_on(async {
        let manager = if mode == "write" {
            FileStorageManager::create(path).unwrap()
        } else {
            FileStorageManager::open(path).unwrap()
        };
        let client = Client::new(LocalEngine::new(manager));
        let mut conn = client.connect().await.unwrap();
        if mode == "write" {
            conn.execute("CREATE TABLE t (id INT NOT NULL, label VARCHAR(20))", &[])
                .await
                .unwrap();
            count(
                &mut conn,
                "INSERT INTO t VALUES (?, ?)",
                &[Value::Int(7), Value::String("persisted".into())],
            )
            .await;
            let mut tx = conn.begin_transaction().await.unwrap();
            count(&mut tx, "INSERT INTO t VALUES (8, 'discarded')", &[]).await;
        } else {
            assert_eq!(
                rows(&mut conn, "SELECT * FROM t", &[]).await,
                vec![vec![Value::Int(7), Value::String("persisted".into())]]
            );
            count(&mut conn, "UPDATE t SET label = 'persisted'", &[]).await;
        }
    });
}

#[test]
fn test_reopen_in_separate_processes_and_process_locking() {
    let dir = Temp::new();
    worker(&dir.file(), "write");
    worker(&dir.file(), "read");
    let manager = FileStorageManager::open(dir.file()).unwrap();
    assert!(
        matches!(FileStorageManager::open(dir.file()), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
    );
    worker(&dir.file(), "locked");
    drop(manager);
    worker(&dir.file(), "read");
}

#[test]
fn test_scan_snapshot_keeps_file_locked_until_cursor_drop() {
    block_on(async {
        let dir = Temp::new();
        let manager = FileStorageManager::create(dir.file()).unwrap();
        {
            let client = Client::new(LocalEngine::new(manager.clone()));
            let mut conn = client.connect().await.unwrap();
            conn.execute("CREATE TABLE t (id INT)", &[]).await.unwrap();
            count(&mut conn, "INSERT INTO t VALUES (1)", &[]).await;
        }
        let tx = manager.begin_transaction().await.unwrap();
        let Some(RelationId::Table(id)) = tx.resolve_relation("t").await.unwrap() else {
            panic!("table expected")
        };
        let mut scan = tx.scan(id).await.unwrap();
        tx.rollback().unwrap();
        drop(manager);
        assert!(
            matches!(FileStorageManager::open(dir.file()), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
        );
        assert_eq!(
            scan.next().await.unwrap().unwrap().values,
            vec![Value::Int(1)]
        );
        drop(scan);
        assert!(FileStorageManager::open(dir.file()).is_ok());
    });
}

#[test]
fn test_reject_corruption_versions_and_truncation_without_modifying_files() {
    block_on(async {
        let dir = Temp::new();
        {
            let client = Client::new(LocalEngine::new(
                FileStorageManager::create(dir.file()).unwrap(),
            ));
            let mut conn = client.connect().await.unwrap();
            conn.execute("CREATE TABLE t (id INT)", &[]).await.unwrap();
            count(&mut conn, "INSERT INTO t VALUES (1)", &[]).await;
        }
        let original = std::fs::read(dir.file()).unwrap();
        let row = original
            .as_chunks::<PAGE_SIZE>()
            .0
            .iter()
            .position(|p| &p[..8] == b"RSQLPG01" && p[28] == 2)
            .unwrap()
            * PAGE_SIZE;
        for case in 0..6 {
            let path = dir.0.join(format!("bad-{case}.db"));
            let mut bytes = original.clone();
            match case {
                0 => {
                    bytes[0] ^= 1;
                    bytes[PAGE_SIZE] ^= 1;
                }
                1 => {
                    for slot in 0..2 {
                        let start = slot * PAGE_SIZE;
                        bytes[start + 8..start + 12].copy_from_slice(&99u32.to_le_bytes());
                        let hash = bytes[start..start + PAGE_SIZE - 8]
                            .iter()
                            .fold(0xcbf29ce484222325u64, |h, b| {
                                (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
                            });
                        bytes[start + PAGE_SIZE - 8..start + PAGE_SIZE]
                            .copy_from_slice(&hash.to_le_bytes());
                    }
                }
                2 => {
                    bytes[PAGE_SIZE - 1] ^= 1;
                    bytes[PAGE_SIZE * 2 - 1] ^= 1;
                }
                3 => {
                    bytes.pop();
                }
                4 => bytes[row + 32] ^= 1,
                _ => {
                    // A bad root reference with a valid checksum exercises
                    // reference validation independently of checksum rejection.
                    bytes[24..32].copy_from_slice(&u64::MAX.to_le_bytes());
                    let hash = bytes[..PAGE_SIZE - 8]
                        .iter()
                        .fold(0xcbf29ce484222325u64, |h, b| {
                            (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
                        });
                    bytes[PAGE_SIZE - 8..PAGE_SIZE].copy_from_slice(&hash.to_le_bytes());
                }
            }
            std::fs::write(&path, &bytes).unwrap();
            assert!(FileStorageManager::open(&path).is_err(), "case {case}");
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
        }
        assert!(
            matches!(FileStorageManager::create(dir.file()), Err(e) if e.kind() == io::ErrorKind::AlreadyExists)
        );
        assert_eq!(std::fs::read(dir.file()).unwrap(), original);
        assert!(
            FileStorageManager::open_with_options(
                dir.file(),
                FileStorageOptions { buffer_pages: 0 }
            )
            .is_err()
        );
        assert_eq!(std::fs::read(dir.file()).unwrap(), original);
    });
}

async fn key_index_contract<SM: StorageManager>(storage: SM) {
    sql::key_index_contract(&Client::new(LocalEngine::new(storage))).await;
}

#[test]
fn test_sql_keys_and_indexes_share_memory_file_contract_and_reopen() {
    block_on(async {
        key_index_contract(SerialStorageManager::new()).await;
        let dir = Temp::new();
        key_index_contract(
            FileStorageManager::create_with_options(
                dir.file(),
                FileStorageOptions { buffer_pages: 1 },
            )
            .unwrap(),
        )
        .await;
        let storage = FileStorageManager::open(dir.file()).unwrap();
        let client = Client::new(LocalEngine::new(storage));
        let mut conn = client.connect().await.unwrap();
        assert_eq!(
            rows(&mut conn, "SELECT id FROM persistent WHERE label=10", &[]).await,
            vec![vec![Value::Int(1)]]
        );
        assert!(
            conn.execute("INSERT INTO persistent VALUES (1,30)", &[])
                .await
                .is_err()
        );
        assert!(
            conn.execute("UPDATE persistent SET label=10 WHERE id=2", &[])
                .await
                .is_err()
        );
        conn.execute("DROP INDEX persistent_ix", &[]).await.unwrap();
    });
}

#[test]
fn test_indexed_select_reads_only_matching_file_rows() {
    block_on(async {
        let dir = Temp::new();
        let storage = FileStorageManager::create_with_options(
            dir.file(),
            FileStorageOptions { buffer_pages: 1 },
        )
        .unwrap();
        let client = Client::new(LocalEngine::new(storage.clone()));
        let mut conn = client.connect().await.unwrap();
        conn.execute("CREATE TABLE t (id INT, value INT)", &[])
            .await
            .unwrap();
        let tuples = (0..80)
            .map(|n| format!("({n},{n})"))
            .collect::<Vec<_>>()
            .join(",");
        conn.execute(&format!("INSERT INTO t VALUES {tuples}"), &[])
            .await
            .unwrap();
        conn.execute("CREATE INDEX ix ON t(id)", &[]).await.unwrap();
        let before = storage.buffer_pool_stats().unwrap().disk_reads;
        assert_eq!(
            rows(&mut conn, "SELECT value FROM t WHERE id=17", &[]).await,
            vec![vec![Value::Int(17)]]
        );
        let indexed_reads = storage.buffer_pool_stats().unwrap().disk_reads - before;
        let before = storage.buffer_pool_stats().unwrap().disk_reads;
        assert_eq!(
            rows(&mut conn, "SELECT value FROM t WHERE id+0=17", &[]).await,
            vec![vec![Value::Int(17)]]
        );
        let scan_reads = storage.buffer_pool_stats().unwrap().disk_reads - before;
        assert!(indexed_reads <= 1, "index read {indexed_reads} pages");
        assert!(scan_reads >= 79, "scan read {scan_reads} pages");
    });
}

async fn physical_index_contract<
    SM: StorageManager<TableId = u64, ColumnId = u64, IndexId = u64, RowId = u64>,
>(
    storage: SM,
) {
    use engine::helpers::DataType;
    use local_engine::storage::{
        StorageError,
        rows::{IndexSearch, RowWrite},
        schema::{ColumnSpec, CreateIndex, CreateTable, IndexAccess, SchemaWrite},
    };
    use std::ops::Bound;
    let mut tx = storage.begin_transaction().await.unwrap();
    let table_id = tx
        .create_table(CreateTable {
            name: "t".into(),
            columns: ["a", "b", "c"]
                .map(|name| ColumnSpec {
                    name: name.into(),
                    data_type: DataType::Int,
                    is_nullable: true,
                })
                .into(),
        })
        .await
        .unwrap();
    let tuples: Vec<_> = (1..=3)
        .flat_map(|a| {
            (1..=3).flat_map(move |b| {
                (1..=3).map(move |c| vec![Value::Int(a), Value::Int(b), Value::Int(c)])
            })
        })
        .collect();
    tx.insert(
        table_id,
        &tuples.iter().map(Vec::as_slice).collect::<Vec<_>>(),
    )
    .await
    .unwrap();
    let index = tx
        .create_index(CreateIndex {
            table_id,
            name: "triple".into(),
            columns: vec![1, 2, 3],
            is_unique: true,
            access: IndexAccess::Ordered,
        })
        .await
        .unwrap();
    assert_eq!(tx.resolve_index("triple").await.unwrap(), Some(index));
    use local_engine::storage::catalog::CatalogObjectId;
    assert!(
        tx.get_dependents(CatalogObjectId::Column(table_id, 1))
            .await
            .unwrap()
            .iter()
            .any(|id| matches!(id, CatalogObjectId::Index(found) if *found == index))
    );
    assert!(
        tx.get_dependents(CatalogObjectId::Index(index))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        tx.get_dependents(CatalogObjectId::Index(u64::MAX)).await,
        Err(StorageError::NotFound(_))
    ));

    assert_eq!(
        tx.get_table(table_id).await.unwrap().unwrap().indexes.len(),
        1
    );
    let bounds = [
        Bound::Unbounded,
        Bound::Included(0),
        Bound::Excluded(1),
        Bound::Included(2),
        Bound::Excluded(2),
        Bound::Included(3),
        Bound::Excluded(4),
    ];
    for prefix_len in 0..3 {
        let prefix = vec![Value::Int(2); prefix_len];
        for lower in &bounds {
            for upper in &bounds {
                let convert = |bound: &Bound<i64>| (*bound).map(Value::Int);
                let result = tx
                    .lookup(
                        index,
                        IndexSearch::PrefixRange {
                            prefix: prefix.clone(),
                            lower: convert(lower),
                            upper: convert(upper),
                        },
                    )
                    .await;
                let val = |b: &Bound<i64>| match b {
                    Bound::Included(n) | Bound::Excluded(n) => Some(*n),
                    _ => None,
                };
                if matches!((val(lower),val(upper)), (Some(a),Some(b)) if a>b) {
                    assert!(matches!(result, Err(StorageError::InvalidInput(_))));
                    continue;
                }
                let mut actual = result
                    .unwrap()
                    .collect::<Vec<_>>()
                    .await
                    .into_iter()
                    .map(|r| r.unwrap().row_id)
                    .collect::<Vec<_>>();
                actual.sort();
                let expected: Vec<_> = tuples
                    .iter()
                    .enumerate()
                    .filter(|(_, row)| {
                        if row[..prefix_len] != prefix {
                            return false;
                        }
                        let Value::Int(n) = row[prefix_len] else {
                            panic!()
                        };
                        let low = match lower {
                            Bound::Unbounded => true,
                            Bound::Included(v) => n >= *v,
                            Bound::Excluded(v) => n > *v,
                        };
                        let high = match upper {
                            Bound::Unbounded => true,
                            Bound::Included(v) => n <= *v,
                            Bound::Excluded(v) => n < *v,
                        };
                        low && high
                    })
                    .map(|(i, _)| i as u64 + 1)
                    .collect();
                assert_eq!(
                    actual, expected,
                    "prefix {prefix_len}, {lower:?}, {upper:?}"
                );
            }
        }
    }
    for search in [
        IndexSearch::Exact {
            key: vec![Value::Int(1)],
        },
        IndexSearch::Exact {
            key: vec![Value::Int(1), Value::Int(1), Value::String("x".into())],
        },
        IndexSearch::PrefixRange {
            prefix: vec![Value::Int(1); 3],
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        },
    ] {
        assert!(matches!(
            tx.lookup(index, search).await,
            Err(StorageError::InvalidInput(_))
        ));
    }
    assert!(matches!(
        tx.lookup(
            index,
            IndexSearch::Exact {
                key: vec![Value::Null; 3]
            }
        )
        .await,
        Err(StorageError::UnsupportedOperation(_))
    ));
    let mut snapshot = tx
        .lookup(
            index,
            IndexSearch::Exact {
                key: vec![Value::Int(1); 3],
            },
        )
        .await
        .unwrap();
    tx.update(
        table_id,
        &[(1, &[Value::Int(9), Value::Int(9), Value::Int(9)])],
    )
    .await
    .unwrap();
    assert_eq!(
        snapshot.next().await.unwrap().unwrap().values,
        vec![Value::Int(1); 3]
    );
    drop(snapshot);
    assert!(
        tx.lookup(
            index,
            IndexSearch::Exact {
                key: vec![Value::Int(1); 3]
            }
        )
        .await
        .unwrap()
        .next()
        .await
        .is_none()
    );
    // A failed unique batch preserves all earlier pending rows and index entries.
    assert!(matches!(
        tx.insert(table_id, &[&[Value::Int(9), Value::Int(9), Value::Int(9)]])
            .await,
        Err(StorageError::ConstraintViolation(_))
    ));
    assert!(matches!(
        tx.update(
            table_id,
            &[(2, &[Value::Int(9), Value::Int(9), Value::Int(9)])]
        )
        .await,
        Err(StorageError::ConstraintViolation(_))
    ));
    assert!(
        tx.lookup(
            index,
            IndexSearch::Exact {
                key: vec![Value::Int(1), Value::Int(1), Value::Int(2)]
            }
        )
        .await
        .unwrap()
        .next()
        .await
        .is_some()
    );
    let exact = tx
        .create_index(CreateIndex {
            table_id,
            name: "exact".into(),
            columns: vec![1],
            is_unique: false,
            access: IndexAccess::Exact,
        })
        .await
        .unwrap();
    assert!(matches!(
        tx.lookup(
            exact,
            IndexSearch::PrefixRange {
                prefix: vec![],
                lower: Bound::Unbounded,
                upper: Bound::Unbounded
            }
        )
        .await,
        Err(StorageError::UnsupportedOperation(_))
    ));
    for columns in [vec![], vec![1, 1], vec![99]] {
        assert!(matches!(
            tx.create_index(CreateIndex {
                table_id,
                name: "invalid".into(),
                columns,
                is_unique: false,
                access: IndexAccess::Ordered
            })
            .await,
            Err(StorageError::InvalidInput(_))
        ));
    }
    tx.commit().await.unwrap();
    let tx = storage.begin_transaction().await.unwrap();
    assert!(
        tx.lookup(
            index,
            IndexSearch::Exact {
                key: vec![Value::Int(9), Value::Int(9), Value::Int(9)]
            }
        )
        .await
        .unwrap()
        .next()
        .await
        .is_some()
    );
    tx.rollback().unwrap();
}

#[test]
fn test_ordered_index_storage_contract_and_snapshot_consistency() {
    block_on(async {
        physical_index_contract(SerialStorageManager::new()).await;
        let dir = Temp::new();
        physical_index_contract(
            FileStorageManager::create_with_options(
                dir.file(),
                FileStorageOptions { buffer_pages: 1 },
            )
            .unwrap(),
        )
        .await;
    });
}

async fn scalar_index_contract<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut conn = client.connect().await.unwrap();
    conn.execute(
        "CREATE TABLE scalars (n FLOAT, txt VARCHAR(50), d DATE, at TIME, b BOOLEAN)",
        &[],
    )
    .await
    .unwrap();
    let first = vec![
        Value::Float(-0.0),
        Value::String("é".into()),
        Value::Date("-0001-01-01".parse().unwrap()),
        Value::Time("23:59:59".parse().unwrap()),
        Value::Boolean(false),
    ];
    let second = vec![
        Value::Float(2.5),
        Value::String("a".into()),
        Value::Date("2026-01-01".parse().unwrap()),
        Value::Time("00:00:00".parse().unwrap()),
        Value::Boolean(true),
    ];
    conn.execute("INSERT INTO scalars VALUES (?,?,?,?,?)", &first)
        .await
        .unwrap();
    conn.execute("INSERT INTO scalars VALUES (?,?,?,?,?)", &second)
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO scalars VALUES (NULL,NULL,NULL,NULL,NULL),(NULL,NULL,NULL,NULL,NULL)",
        &[],
    )
    .await
    .unwrap();
    for column in ["n", "txt", "d", "at", "b"] {
        conn.execute(
            &format!("CREATE UNIQUE INDEX ix_{column} ON scalars({column})"),
            &[],
        )
        .await
        .unwrap();
    }
    for (column, value) in ["n", "txt", "d", "at", "b"].into_iter().zip(&first) {
        assert_eq!(
            rows(
                &mut conn,
                &format!("SELECT * FROM scalars WHERE {column}=$1"),
                std::slice::from_ref(value)
            )
            .await,
            vec![first.clone()]
        );
    }
    assert_eq!(
        rows(&mut conn, "SELECT n FROM scalars WHERE n=0", &[]).await,
        vec![vec![Value::Float(-0.0)]]
    );
    assert_eq!(
        rows(&mut conn, "SELECT n FROM scalars WHERE n IS NULL", &[])
            .await
            .len(),
        2
    );
    assert!(
        rows(&mut conn, "SELECT * FROM scalars WHERE n=NULL", &[])
            .await
            .is_empty()
    );
    assert_eq!(
        rows(
            &mut conn,
            "SELECT txt FROM scalars WHERE txt >= 'a' ORDER BY txt",
            &[]
        )
        .await,
        vec![
            vec![Value::String("a".into())],
            vec![Value::String("é".into())]
        ]
    );
    assert_eq!(
        rows(
            &mut conn,
            "SELECT n FROM scalars WHERE d < $1",
            &[second[2].clone()]
        )
        .await,
        vec![vec![Value::Float(-0.0)]]
    );
    assert!(matches!(
        conn.execute("INSERT INTO scalars VALUES (0.0,NULL,NULL,NULL,NULL)", &[])
            .await,
        Err(ExecutionError::ConstraintViolation(_))
    ));
    conn.execute("DELETE FROM scalars WHERE n=0.0", &[])
        .await
        .unwrap();
    conn.execute("INSERT INTO scalars VALUES (0.0,NULL,NULL,NULL,NULL)", &[])
        .await
        .unwrap();
    assert_eq!(
        rows(&mut conn, "SELECT n FROM scalars WHERE n=0.0", &[]).await,
        vec![vec![Value::Float(0.0)]]
    );
}

#[test]
fn test_scalar_index_ordering_nulls_and_signed_zero_on_both_providers() {
    block_on(async {
        scalar_index_contract(SerialStorageManager::new()).await;
        let dir = Temp::new();
        scalar_index_contract(FileStorageManager::create(dir.file()).unwrap()).await;
    });
}
