//! #31: real-provider ownership and cancellation, without sleeps or a runtime.
use engine::{
    Client,
    connection::Executable,
    helpers::{
        DataType, ResultSet, Value,
        errors::{ExecutionError, TransactionError},
    },
};
use file_storage::{FileStorageManager, FileStorageOptions};
use futures::{
    StreamExt,
    executor::block_on,
    task::{ArcWake, waker},
};
use in_memory_storage::serial::SerialStorageManager;
use local_engine::{
    LocalEngine,
    storage::{
        StorageManager, Transaction,
        catalog::CatalogRead,
        schema::{ColumnSpec, CreateTable, SchemaWrite},
    },
};
use std::{
    future::Future,
    io,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        loop {
            let dir = std::env::temp_dir().join(format!(
                "database-lifecycle-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match std::fs::create_dir(&dir) {
                Ok(()) => return Self(dir),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("{e}"),
            }
        }
    }
    fn file(&self) -> PathBuf {
        self.0.join("data.db")
    }
    fn storage(&self) -> FileStorageManager {
        FileStorageManager::create_with_options(self.file(), FileStorageOptions { buffer_pages: 2 })
            .unwrap()
    }
    fn assert_released(&self) {
        drop(FileStorageManager::open(self.file()).unwrap());
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn poll<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}
fn ready<F: Future>(future: F) -> F::Output {
    match poll(std::pin::pin!(future)) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("operation unexpectedly retained database exclusion"),
    }
}
#[derive(Default)]
struct WakeCount(AtomicUsize);
impl ArcWake for WakeCount {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.fetch_add(1, Ordering::SeqCst);
    }
}
async fn ids(session: &mut impl Executable) -> Vec<i64> {
    let ResultSet::Rows(rows) = session
        .execute("SELECT id FROM t ORDER BY id", &[])
        .await
        .unwrap()
    else {
        panic!("rows expected")
    };
    rows.collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|row| {
            let row = row.unwrap();
            let Value::Int(id) = row[0] else {
                panic!("integer expected")
            };
            id
        })
        .collect()
}
async fn setup(session: &mut impl Executable) {
    session
        .execute("CREATE TABLE t (id INT PRIMARY KEY)", &[])
        .await
        .unwrap();
    session
        .execute("CREATE INDEX ix ON t(id)", &[])
        .await
        .unwrap();
    session
        .execute("INSERT INTO t VALUES (1)", &[])
        .await
        .unwrap();
}

async fn guard_lifecycle<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut owner = client.connect().await.unwrap();
    let mut observer = client.connect().await.unwrap();
    setup(&mut owner).await;
    let mut expected = vec![1];
    for (index, finish) in [
        "commit",
        "rollback",
        "drop",
        "unpolled_commit",
        "unpolled_rollback",
        "failed_commit",
    ]
    .into_iter()
    .enumerate()
    {
        let id = index as i64 + 2;
        let name = format!("pending_{index}");
        let mut tx = owner.begin_transaction().await.unwrap();
        tx.execute("INSERT INTO t VALUES (?)", &[Value::Int(id)])
            .await
            .unwrap();
        tx.execute(&format!("CREATE TABLE {name} (id INT UNIQUE)"), &[])
            .await
            .unwrap();
        tx.execute(&format!("CREATE INDEX {name}_ix ON {name}(id)"), &[])
            .await
            .unwrap();
        if finish == "failed_commit" {
            assert!(matches!(
                tx.execute("INSERT INTO t VALUES (1)", &[]).await,
                Err(ExecutionError::ConstraintViolation(_))
            ));
            assert!(matches!(
                tx.execute("SELECT 1", &[]).await,
                Err(ExecutionError::InvalidQuery(_))
            ));
        }
        let count = Arc::new(WakeCount::default());
        let wake = waker(count.clone());
        let mut waiting = Box::pin(observer.begin_transaction());
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&wake))
                .is_pending()
        );
        match finish {
            "commit" => {
                ready(tx.commit()).unwrap();
                expected.push(id);
            }
            "rollback" => ready(tx.rollback()).unwrap(),
            "unpolled_commit" => drop(tx.commit()),
            "unpolled_rollback" => drop(tx.rollback()),
            "failed_commit" => assert!(matches!(
                ready(tx.commit()),
                Err(TransactionError::InvalidState(_))
            )),
            _ => drop(tx),
        }
        assert!(
            count.0.load(Ordering::SeqCst) > 0,
            "cleanup must wake a blocked transaction"
        );
        let mut other = ready(waiting).unwrap();
        assert_eq!(ids(&mut other).await, expected, "{finish}");
        let query = other.execute(&format!("SELECT * FROM {name}"), &[]).await;
        if finish == "commit" {
            assert!(query.is_ok());
        } else {
            assert!(matches!(query, Err(ExecutionError::InvalidQuery(_))));
        }
        other.rollback().await.unwrap();
        // The originating session is reusable only after its cleanup completed.
        assert_eq!(ids(&mut owner).await, expected);
    }
}

#[test]
fn test_real_guards_complete_drop_and_unpolled_completion_release_resources() {
    block_on(async {
        guard_lifecycle(SerialStorageManager::new()).await;
        let dir = Temp::new();
        guard_lifecycle(dir.storage()).await;
        dir.assert_released();
    });
}

async fn cancelled_provider_begin<SM: StorageManager>(storage: SM) {
    for (index, finish) in ["commit", "rollback", "drop", "unpolled_commit"]
        .into_iter()
        .enumerate()
    {
        let name = format!("private_{index}");
        let mut tx = storage.begin_transaction().await.unwrap();
        tx.create_table(CreateTable {
            name: name.clone(),
            columns: vec![ColumnSpec {
                name: "id".into(),
                data_type: DataType::Int,
                is_nullable: false,
            }],
        })
        .await
        .unwrap();
        let mut cancelled = Box::pin(storage.begin_transaction());
        assert!(poll(cancelled.as_mut()).is_pending());
        drop(cancelled);
        let count = Arc::new(WakeCount::default());
        let wake = waker(count.clone());
        let mut successor = Box::pin(storage.begin_transaction());
        assert!(
            successor
                .as_mut()
                .poll(&mut Context::from_waker(&wake))
                .is_pending()
        );
        match finish {
            "commit" => ready(tx.commit()).unwrap(),
            "rollback" => tx.rollback().unwrap(),
            "unpolled_commit" => drop(tx.commit()),
            _ => drop(tx),
        }
        assert!(count.0.load(Ordering::SeqCst) > 0);
        let tx = ready(successor).unwrap();
        assert_eq!(
            tx.resolve_relation(&name).await.unwrap().is_some(),
            finish == "commit"
        );
        tx.rollback().unwrap();
    }
    drop(storage.begin_transaction()); // An unpolled acquisition never owns exclusion.
    ready(storage.begin_transaction())
        .unwrap()
        .rollback()
        .unwrap();
}

#[test]
fn test_cancelled_provider_acquisition_does_not_block_successor() {
    block_on(async {
        cancelled_provider_begin(SerialStorageManager::new()).await;
        let dir = Temp::new();
        cancelled_provider_begin(dir.storage()).await;
        dir.assert_released();
    });
}

async fn cancelled_session_begin<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut owner = client.connect().await.unwrap();
    setup(&mut owner).await;
    for implicit in [false, true] {
        let mut tx = owner.begin_transaction().await.unwrap();
        let mut cancelled = client.connect().await.unwrap();
        if implicit {
            let mut future = Box::pin(cancelled.execute("INSERT INTO t VALUES (99)", &[]));
            assert!(poll(future.as_mut()).is_pending());
        } else {
            let mut future = Box::pin(cancelled.begin_transaction());
            assert!(poll(future.as_mut()).is_pending());
        }
        assert!(matches!(
            ready(cancelled.execute("SELECT 1", &[])),
            Err(ExecutionError::ConnectionLost(_))
        ));
        assert!(matches!(
            ready(cancelled.begin_transaction()),
            Err(TransactionError::InvalidState(_))
        ));
        drop(cancelled);
        let mut next = client.connect().await.unwrap();
        let mut waiting = Box::pin(next.begin_transaction());
        assert!(poll(waiting.as_mut()).is_pending());
        tx.execute("UPDATE t SET id=id+1", &[]).await.unwrap();
        tx.commit().await.unwrap();
        let mut next_tx = ready(waiting).unwrap();
        assert_eq!(ids(&mut next_tx).await, vec![if implicit { 3 } else { 2 }]);
        next_tx.rollback().await.unwrap();
    }
    let mut conn = client.connect().await.unwrap();
    drop(conn.begin_transaction());
    assert_eq!(ids(&mut conn).await, vec![3]);
}

#[test]
fn test_cancelled_session_startup_is_unusable_without_leaking_database_lock() {
    block_on(async {
        cancelled_session_begin(SerialStorageManager::new()).await;
        let dir = Temp::new();
        cancelled_session_begin(dir.storage()).await;
        dir.assert_released();
    });
}

async fn cancelled_production<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut owner = client.connect().await.unwrap();
    let mut observer = client.connect().await.unwrap();
    owner
        .execute("CREATE TABLE t (id INT PRIMARY KEY)", &[])
        .await
        .unwrap();
    let tuples = (1..=300)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(",");
    owner
        .execute(&format!("INSERT INTO t VALUES {tuples}"), &[])
        .await
        .unwrap();
    for ordered in [false, true] {
        let query = if ordered {
            "SELECT id FROM t ORDER BY id DESC"
        } else {
            "SELECT id FROM t"
        };
        let mut production = Box::pin(owner.execute(query, &[]));
        assert!(poll(production.as_mut()).is_pending()); // Execution yields between scan batches.
        let mut waiting = Box::pin(observer.begin_transaction());
        assert!(poll(waiting.as_mut()).is_pending());
        drop(production);
        ready(waiting).unwrap().rollback().await.unwrap();
        owner.execute("SELECT 1", &[]).await.unwrap();
        for finish in ["rollback", "drop", "commit"] {
            let mut tx = owner.begin_transaction().await.unwrap();
            tx.execute("INSERT INTO t VALUES (999)", &[]).await.unwrap();
            tx.execute("CREATE TABLE cancelled (id INT)", &[])
                .await
                .unwrap();
            let mut production = Box::pin(tx.execute(query, &[]));
            assert!(poll(production.as_mut()).is_pending());
            let mut waiting = Box::pin(observer.begin_transaction());
            assert!(poll(waiting.as_mut()).is_pending());
            drop(production);
            assert!(matches!(
                tx.execute("SELECT 1", &[]).await,
                Err(ExecutionError::InvalidQuery(_))
            ));
            assert!(
                poll(waiting.as_mut()).is_pending(),
                "aborted transaction retains exclusion until cleanup"
            );
            match finish {
                "rollback" => tx.rollback().await.unwrap(),
                "commit" => assert!(matches!(
                    tx.commit().await,
                    Err(TransactionError::InvalidState(_))
                )),
                _ => drop(tx),
            }
            let mut other = ready(waiting).unwrap();
            let ResultSet::Rows(mut result) = other
                .execute("SELECT id FROM t WHERE id=999", &[])
                .await
                .unwrap()
            else {
                panic!()
            };
            assert!(result.next().await.is_none());
            assert!(matches!(
                other.execute("SELECT * FROM cancelled", &[]).await,
                Err(ExecutionError::InvalidQuery(_))
            ));
            other.rollback().await.unwrap();
            owner.execute("SELECT 1", &[]).await.unwrap();
        }
    }
}

#[test]
fn test_real_scan_and_sort_cancellation_preserve_session_and_transaction_policy() {
    block_on(async {
        cancelled_production(SerialStorageManager::new()).await;
        let dir = Temp::new();
        cancelled_production(dir.storage()).await;
        dir.assert_released();
    });
}
