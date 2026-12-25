use engine::{
    Client,
    connection::Executable,
    helpers::{ResultSet, RowSet, Value, errors::ExecutionError},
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
async fn cursor(session: &mut impl Executable, sql: &str, parameters: &[Value]) -> RowSet {
    let ResultSet::Rows(rows) = session.execute(sql, parameters).await.unwrap() else {
        panic!("rows expected: {sql}")
    };
    rows
}
async fn rows(session: &mut impl Executable, sql: &str, parameters: &[Value]) -> Vec<Vec<Value>> {
    cursor(session, sql, parameters)
        .await
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap()
}
async fn count(session: &mut impl Executable, sql: &str, parameters: &[Value]) -> u64 {
    let ResultSet::DMLSuccess {
        affected_rows: Some(count),
    } = session.execute(sql, parameters).await.unwrap()
    else {
        panic!("mutation expected")
    };
    count
}

// Exactly the same SQL, parameter, transaction and cursor assertions run against
// both providers. Provider-specific reopen/cache/locking tests are below.
async fn sql_contract<SM: StorageManager>(storage: SM) -> Vec<Vec<Value>> {
    let client = Client::new(LocalEngine::new(storage));
    let mut conn = client.connect().await.unwrap();
    conn.execute(
        "CREATE TABLE users (id INT NOT NULL, name VARCHAR(60000), score FLOAT)",
        &[],
    )
    .await
    .unwrap();
    conn.execute("CREATE TABLE IF NOT EXISTS users (ignored BOOLEAN)", &[])
        .await
        .unwrap();
    assert!(
        conn.execute("CREATE TABLE users (id INT)", &[])
            .await
            .is_err()
    );
    assert_eq!(
        count(
            &mut conn,
            "INSERT INTO users (id, name, score) VALUES (?, ?, ?), (?, ?, ?)",
            &[
                Value::Int(1),
                Value::String("Ada".into()),
                Value::Float(1.5),
                Value::Int(2),
                Value::String("Grace".into()),
                Value::Float(2.5)
            ]
        )
        .await,
        2
    );
    let empty = cursor(
        &mut conn,
        "SELECT u.id AS key, u.name FROM users u WHERE FALSE",
        &[],
    )
    .await;
    assert_eq!(empty.columns()[0].name, "key");
    assert_eq!(empty.columns().len(), 2);
    assert!(empty.collect::<Vec<_>>().await.is_empty());
    assert_eq!(
        rows(
            &mut conn,
            "SELECT name FROM users WHERE id >= $1 ORDER BY id DESC LIMIT $2",
            &[Value::Int(1), Value::Int(1)]
        )
        .await,
        vec![vec![Value::String("Grace".into())]]
    );
    assert_eq!(
        count(
            &mut conn,
            "UPDATE users SET id = id + 10, score = id WHERE id = 1",
            &[]
        )
        .await,
        1
    );
    assert_eq!(
        count(&mut conn, "DELETE FROM users WHERE id = 2", &[]).await,
        1
    );
    assert_eq!(
        count(&mut conn, "DELETE FROM users WHERE id = 99", &[]).await,
        0
    );
    assert!(matches!(
        conn.execute(
            "INSERT INTO users VALUES (3, 'ok', 0), (NULL, 'bad', 0)",
            &[]
        )
        .await,
        Err(ExecutionError::ConstraintViolation(_))
    ));
    assert!(matches!(
        conn.execute("SELECT ?", &[]).await,
        Err(ExecutionError::InvalidParameters(_))
    ));
    assert!(matches!(
        conn.execute("SELECT DISTINCT id FROM users", &[]).await,
        Err(ExecutionError::UnsupportedFeature(_))
    ));
    let large = "é".repeat(20000);
    count(
        &mut conn,
        "INSERT INTO users VALUES (?, ?, ?)",
        &[Value::Int(3), Value::String(large.clone()), Value::Null],
    )
    .await;
    assert_eq!(
        rows(&mut conn, "SELECT name FROM users WHERE id = 3", &[]).await,
        vec![vec![Value::String(large)]]
    );
    {
        let mut tx = conn.begin_transaction().await.unwrap();
        count(&mut tx, "UPDATE users SET name = 'rolled back'", &[]).await;
        tx.execute("ALTER TABLE users RENAME TO people", &[])
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
    {
        let mut tx = conn.begin_transaction().await.unwrap();
        count(&mut tx, "DELETE FROM users", &[]).await;
        // Drop the public guard with unfinished work.
    }
    {
        let mut tx = conn.begin_transaction().await.unwrap();
        count(&mut tx, "INSERT INTO users (id) VALUES (9)", &[]).await;
        assert!(tx.execute("SELECT missing FROM users", &[]).await.is_err());
        assert!(tx.commit().await.is_err());
    }
    let mut abandoned = cursor(&mut conn, "SELECT * FROM users", &[]).await;
    abandoned.close();
    assert!(abandoned.next().await.is_none());
    conn.execute("ALTER TABLE users RENAME COLUMN name TO label", &[])
        .await
        .unwrap();
    conn.execute(
        "CREATE TABLE scalar (b BOOLEAN, d DATE, at TIME, code CHAR(2))",
        &[],
    )
    .await
    .unwrap();
    let values = vec![
        Value::Boolean(true),
        Value::Date("2026-12-25".parse().unwrap()),
        Value::Time("12:30:00.123".parse().unwrap()),
        Value::String("é日".into()),
    ];
    count(&mut conn, "INSERT INTO scalar VALUES (?, ?, ?, ?)", &values).await;
    assert_eq!(
        rows(&mut conn, "SELECT * FROM scalar", &[]).await,
        vec![values]
    );
    conn.execute("CREATE TABLE disposable (id INT)", &[])
        .await
        .unwrap();
    conn.execute("DROP TABLE disposable", &[]).await.unwrap();
    let expected = rows(&mut conn, "SELECT id, score FROM users ORDER BY id", &[]).await;
    let mut second = client.connect().await.unwrap();
    assert_eq!(
        rows(&mut second, "SELECT id, score FROM users ORDER BY id", &[]).await,
        expected
    );
    expected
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
                0 => bytes[0] ^= 1,
                1 => bytes[8..12].copy_from_slice(&99u32.to_le_bytes()),
                2 => bytes[PAGE_SIZE - 1] ^= 1,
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
