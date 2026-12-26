//! #32: controlled serial schedules shared by the memory and file providers.
use engine::{
    Client,
    connection::Executable,
    engine::Engine,
    helpers::{DataType, ResultSet, RowSet, Value, errors::ExecutionError},
};
use file_storage::{FileStorageManager, FileStorageOptions};
use futures::{
    StreamExt,
    executor::block_on,
    task::{ArcWake, waker},
};
use in_memory_storage::serial::SerialStorageManager;
use local_engine::LocalEngine;
use local_engine::storage::{
    StorageManager, Transaction,
    catalog::{CatalogRead, RelationId},
    rows::{IndexSearch, RowRead, RowWrite},
    schema::{
        ColumnSpec, CreateIndex, CreateTable, IndexAccess, SchemaWrite, TableAlteration,
        constraints::{ConstraintKind, CreateConstraint},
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
            let path = std::env::temp_dir().join(format!(
                "database-isolation-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed),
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
    fn storage(&self) -> FileStorageManager {
        FileStorageManager::create_with_options(self.file(), FileStorageOptions { buffer_pages: 2 })
            .unwrap()
    }
    fn assert_reopen(&self) {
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
        Poll::Ready(result) => result,
        Poll::Pending => {
            panic!("transaction failed to progress after its owner released exclusion")
        }
    }
}
fn ints(rows: &[[i64; 2]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().copied().map(Value::Int).collect())
        .collect()
}
async fn read_rows(rows: RowSet) -> Vec<Vec<Value>> {
    rows.collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap()
}
async fn query(session: &mut impl Executable, sql: &str) -> Vec<Vec<Value>> {
    let ResultSet::Rows(rows) = session.execute(sql, &[]).await.unwrap() else {
        panic!("rows expected: {sql}")
    };
    read_rows(rows).await
}
fn affected(result: Result<ResultSet, ExecutionError>) {
    assert!(matches!(
        result,
        Ok(ResultSet::DMLSuccess {
            affected_rows: Some(1)
        })
    ));
}
async fn setup(session: &mut impl Executable) {
    session
        .execute(
            "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL)",
            &[],
        )
        .await
        .unwrap();
    session
        .execute("INSERT INTO accounts VALUES (1,100),(2,200)", &[])
        .await
        .unwrap();
    session
        .execute("CREATE INDEX balances ON accounts(balance)", &[])
        .await
        .unwrap();
}
const ALL: &str = "SELECT id,balance FROM accounts ORDER BY id";
const RANGE: &str = "SELECT id,balance FROM accounts WHERE balance>=150 ORDER BY id";
const SCAN_RANGE: &str = "SELECT id,balance FROM accounts WHERE balance+0>=150 ORDER BY id";

// Each schedule runs unchanged on both real implementations, with a tiny file cache.
macro_rules! shared_test {
    ($test:ident, $contract:ident) => {
        #[test]
        fn $test() {
            block_on(async {
                $contract(SerialStorageManager::new()).await;
                let dir = Temp::new();
                $contract(dir.storage()).await;
                dir.assert_reopen();
            });
        }
    };
}

async fn dirty_read<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut a = client.connect().await.unwrap();
    let mut b = client.connect().await.unwrap();
    setup(&mut a).await;
    for finish in ["commit", "rollback", "drop"] {
        a.execute("DELETE FROM accounts", &[]).await.unwrap();
        a.execute("INSERT INTO accounts VALUES (1,100),(2,200)", &[])
            .await
            .unwrap();
        let mut tx = a.begin_transaction().await.unwrap();
        tx.execute("UPDATE accounts SET balance=90 WHERE id=1", &[])
            .await
            .unwrap();
        tx.execute("DELETE FROM accounts WHERE id=2", &[])
            .await
            .unwrap();
        tx.execute("INSERT INTO accounts VALUES (3,30)", &[])
            .await
            .unwrap();
        let mut read = Box::pin(b.execute(ALL, &[]));
        assert!(poll(read.as_mut()).is_pending());
        assert_eq!(query(&mut tx, ALL).await, ints(&[[1, 90], [3, 30]]));
        assert!(
            poll(read.as_mut()).is_pending(),
            "reader must not see an uncommitted update, insert or delete"
        );
        match finish {
            "commit" => tx.commit().await.unwrap(),
            "rollback" => tx.rollback().await.unwrap(),
            _ => drop(tx),
        }
        let ResultSet::Rows(rows) = ready(read).unwrap() else {
            panic!()
        };
        assert_eq!(
            read_rows(rows).await,
            if finish == "commit" {
                ints(&[[1, 90], [3, 30]])
            } else {
                ints(&[[1, 100], [2, 200]])
            },
            "{finish}"
        );
    }
}
shared_test!(test_other_session_never_reads_uncommitted_rows, dirty_read);

async fn repeated_reads<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut a = client.connect().await.unwrap();
    let mut b = client.connect().await.unwrap();
    let mut c = client.connect().await.unwrap();
    setup(&mut a).await;
    let mut tx = a.begin_transaction().await.unwrap();
    assert_eq!(
        query(&mut tx, "SELECT id,balance FROM accounts WHERE id=1").await,
        ints(&[[1, 100]])
    );
    assert_eq!(query(&mut tx, RANGE).await, ints(&[[2, 200]]));
    let ResultSet::Rows(old_result) = tx.execute(RANGE, &[]).await.unwrap() else {
        panic!()
    };
    let mut update = Box::pin(b.execute("UPDATE accounts SET balance=balance+50 WHERE id<=2", &[]));
    let mut insert = Box::pin(c.execute("INSERT INTO accounts VALUES (3,300)", &[]));
    assert!(poll(update.as_mut()).is_pending());
    assert!(poll(insert.as_mut()).is_pending());
    // Read-only transactions retain exclusion too, including absence/predicate reads.
    for _ in 0..2 {
        assert_eq!(query(&mut tx, ALL).await, ints(&[[1, 100], [2, 200]]));
        assert_eq!(query(&mut tx, RANGE).await, ints(&[[2, 200]]));
        assert_eq!(query(&mut tx, SCAN_RANGE).await, ints(&[[2, 200]]));
        assert!(
            query(&mut tx, "SELECT id,balance FROM accounts WHERE id=3")
                .await
                .is_empty()
        );
        assert!(poll(update.as_mut()).is_pending());
        assert!(poll(insert.as_mut()).is_pending());
    }
    tx.commit().await.unwrap();
    // Either writer may win acquisition. Poll both; each autocommit releases it.
    let mut writers = std::pin::pin!(futures::future::join(update, insert));
    let (update, insert) = match poll(writers.as_mut()) {
        Poll::Ready(results) => results,
        // The second branch may release exclusion and notify the first branch.
        Poll::Pending => ready(writers.as_mut()),
    };
    assert!(matches!(
        update,
        Ok(ResultSet::DMLSuccess {
            affected_rows: Some(2)
        })
    ));
    affected(insert);
    assert_eq!(
        query(&mut a, ALL).await,
        ints(&[[1, 150], [2, 250], [3, 300]])
    );
    assert_eq!(query(&mut a, RANGE).await, query(&mut a, SCAN_RANGE).await);
    // Keeping an unread public result does not hold exclusion or change its snapshot.
    assert_eq!(read_rows(old_result).await, ints(&[[2, 200]]));
}
shared_test!(
    test_repeatable_reads_and_predicates_have_no_phantoms,
    repeated_reads
);

async fn serial_writes<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut a = client.connect().await.unwrap();
    let mut b = client.connect().await.unwrap();
    setup(&mut a).await;
    for finish in ["commit", "rollback", "drop"] {
        a.execute("UPDATE accounts SET balance=100 WHERE id=1", &[])
            .await
            .unwrap();
        let mut tx = a.begin_transaction().await.unwrap();
        let snapshot = query(&mut tx, "SELECT balance FROM accounts WHERE id=1").await;
        let Value::Int(balance) = snapshot[0][0] else {
            panic!()
        };
        tx.execute(
            "UPDATE accounts SET balance=? WHERE id=1",
            &[Value::Int(balance + 10)],
        )
        .await
        .unwrap();
        let mut competing_write =
            Box::pin(b.execute("UPDATE accounts SET balance=balance+20 WHERE id=1", &[]));
        assert!(
            poll(competing_write.as_mut()).is_pending(),
            "dirty writes must wait"
        );
        match finish {
            "commit" => tx.commit().await.unwrap(),
            "rollback" => tx.rollback().await.unwrap(),
            _ => drop(tx),
        }
        affected(ready(competing_write));
        let expected = if finish == "commit" { 130 } else { 120 };
        assert_eq!(
            query(&mut a, "SELECT id,balance FROM accounts WHERE id=1").await,
            ints(&[[1, expected]])
        );
        assert_eq!(
            query(
                &mut a,
                "SELECT id,balance FROM accounts WHERE balance>=120 ORDER BY id"
            )
            .await,
            ints(&[[1, expected], [2, 200]])
        );
    }
}
shared_test!(
    test_writes_use_the_last_committed_state_without_lost_updates,
    serial_writes
);

async fn write_skew<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut a = client.connect().await.unwrap();
    let mut b = client.connect().await.unwrap();
    a.execute(
        "CREATE TABLE doctors (id INT PRIMARY KEY, on_call BOOLEAN NOT NULL)",
        &[],
    )
    .await
    .unwrap();
    a.execute("INSERT INTO doctors VALUES (1,TRUE),(2,TRUE)", &[])
        .await
        .unwrap();
    let mut first = a.begin_transaction().await.unwrap();
    assert_eq!(
        query(
            &mut first,
            "SELECT id FROM doctors WHERE on_call=TRUE ORDER BY id"
        )
        .await,
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    let mut second = Box::pin(b.begin_transaction());
    assert!(poll(second.as_mut()).is_pending());
    first
        .execute("UPDATE doctors SET on_call=FALSE WHERE id=1", &[])
        .await
        .unwrap();
    first.commit().await.unwrap();
    let mut second = ready(second).unwrap();
    let active = query(
        &mut second,
        "SELECT id FROM doctors WHERE on_call=TRUE ORDER BY id",
    )
    .await;
    assert_eq!(
        active,
        vec![vec![Value::Int(2)]],
        "the next decision must see the committed predicate"
    );
    if active.len() > 1 {
        second
            .execute("UPDATE doctors SET on_call=FALSE WHERE id=2", &[])
            .await
            .unwrap();
    }
    second.commit().await.unwrap();
    assert_eq!(
        query(&mut a, "SELECT id FROM doctors WHERE on_call=TRUE").await,
        vec![vec![Value::Int(2)]]
    );
}
shared_test!(
    test_predicate_based_decisions_prevent_write_skew,
    write_skew
);

async fn unique_race<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut a = client.connect().await.unwrap();
    let mut b = client.connect().await.unwrap();
    a.execute(
        "CREATE TABLE reservations (id INT PRIMARY KEY, slot INT UNIQUE)",
        &[],
    )
    .await
    .unwrap();
    a.execute("CREATE UNIQUE INDEX slots ON reservations(slot)", &[])
        .await
        .unwrap();
    for commit in [false, true] {
        a.execute("DELETE FROM reservations", &[]).await.unwrap();
        let mut tx = a.begin_transaction().await.unwrap();
        assert!(
            query(&mut tx, "SELECT id FROM reservations WHERE slot=7")
                .await
                .is_empty()
        );
        let mut competing = Box::pin(b.execute("INSERT INTO reservations VALUES (2,7)", &[]));
        assert!(poll(competing.as_mut()).is_pending());
        tx.execute("INSERT INTO reservations VALUES (1,7)", &[])
            .await
            .unwrap();
        if commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
        let result = ready(competing);
        if commit {
            assert!(matches!(
                result,
                Err(ExecutionError::ConstraintViolation(_))
            ));
            assert_eq!(
                query(&mut b, "SELECT id,slot FROM reservations ORDER BY id").await,
                ints(&[[1, 7]])
            );
            // Autocommit rolled back its failed insert. An explicit new decision may retry.
            b.execute("INSERT INTO reservations VALUES (2,8)", &[])
                .await
                .unwrap();
        } else {
            affected(result);
            assert_eq!(
                query(&mut b, "SELECT id,slot FROM reservations ORDER BY id").await,
                ints(&[[2, 7]])
            );
        }
        assert_eq!(
            query(&mut a, "SELECT id,slot FROM reservations WHERE slot=7").await,
            ints(&[[if commit { 1 } else { 2 }, 7]])
        );
    }
}
shared_test!(
    test_absent_key_races_enforce_uniqueness_after_acquisition,
    unique_race
);

struct Fixture {
    table: u64,
    columns: [u64; 2],
    index: u64,
    rows: [u64; 2],
}
async fn create_fixture<SM>(tx: &mut SM::Tx, name: &str, index_name: &str) -> Fixture
where
    SM: StorageManager<TableId = u64, ColumnId = u64, IndexId = u64, RowId = u64>,
{
    let table = tx
        .create_table(CreateTable {
            name: name.into(),
            columns: ["id", "value"]
                .map(|name| ColumnSpec {
                    name: name.into(),
                    data_type: DataType::Int,
                    is_nullable: false,
                })
                .into(),
        })
        .await
        .unwrap();
    let definition = tx.get_table(table).await.unwrap().unwrap();
    let columns = [definition.columns[0].id, definition.columns[1].id];
    tx.create_constraint(
        table,
        CreateConstraint {
            name: "pk".into(),
            kind: ConstraintKind::PrimaryKey {
                columns: vec![columns[0]],
            },
        },
    )
    .await
    .unwrap();
    let rows = tx
        .insert(
            table,
            &[
                &[Value::Int(1), Value::Int(10)],
                &[Value::Int(2), Value::Int(20)],
            ],
        )
        .await
        .unwrap()
        .try_into()
        .unwrap();
    let index = tx
        .create_index(CreateIndex {
            table_id: table,
            name: index_name.into(),
            columns: vec![columns[1]],
            is_unique: true,
            access: IndexAccess::Ordered,
        })
        .await
        .unwrap();
    Fixture {
        table,
        columns,
        index,
        rows,
    }
}
async fn storage_rows<SM: StorageManager>(
    rows: local_engine::storage::rows::RowStream<SM>,
) -> Vec<Vec<Value>> {
    let mut rows = rows
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|row| row.unwrap().values)
        .collect::<Vec<_>>();
    rows.sort_by_key(|row| match row[0] {
        Value::Int(id) => id,
        _ => panic!("integer id expected"),
    });
    rows
}

async fn publish_catalog<SM>(storage: SM)
where
    SM: StorageManager<TableId = u64, ColumnId = u64, IndexId = u64, RowId = u64>,
{
    for (n, finish) in ["commit", "rollback", "drop"].into_iter().enumerate() {
        let name = format!("created_{n}");
        let index_name = format!("ix_{n}");
        let mut a = storage.begin_transaction().await.unwrap();
        let mut b = Box::pin(storage.begin_transaction());
        assert!(poll(b.as_mut()).is_pending());
        let f = create_fixture::<SM>(&mut a, &name, &index_name).await;
        assert!(
            poll(b.as_mut()).is_pending(),
            "DDL and keys must not publish in separate steps"
        );
        match finish {
            "commit" => a.commit().await.unwrap(),
            "rollback" => a.rollback().unwrap(),
            _ => drop(a),
        }
        let mut b = ready(b).unwrap();
        if finish == "commit" {
            assert!(
                matches!(b.resolve_relation(&name).await.unwrap(), Some(RelationId::Table(id)) if id==f.table)
            );
            let definition = b.get_table(f.table).await.unwrap().unwrap();
            assert_eq!(definition.columns.len(), 2);
            assert_eq!(definition.constraints.len(), 1);
            assert_eq!(definition.indexes.len(), 1);
            assert_eq!(b.resolve_index(&index_name).await.unwrap(), Some(f.index));
            assert_eq!(
                storage_rows::<SM>(
                    b.lookup(
                        f.index,
                        IndexSearch::Exact {
                            key: vec![Value::Int(10)]
                        }
                    )
                    .await
                    .unwrap()
                )
                .await,
                ints(&[[1, 10]])
            );
            assert_eq!(
                storage_rows::<SM>(b.scan(f.table).await.unwrap()).await,
                ints(&[[1, 10], [2, 20]])
            );
            assert!(matches!(
                b.insert(f.table, &[&[Value::Int(3), Value::Int(10)]]).await,
                Err(local_engine::storage::StorageError::ConstraintViolation(_))
            ));
            b.drop_table(f.table).await.unwrap();
        } else {
            assert!(b.resolve_relation(&name).await.unwrap().is_none());
            assert!(b.get_table(f.table).await.unwrap().is_none());
            assert!(b.resolve_index(&index_name).await.unwrap().is_none());
            assert!(b.get_index(f.index).await.unwrap().is_none());
        }
        b.commit().await.unwrap();
    }
}
shared_test!(
    test_new_catalog_rows_and_keys_publish_together,
    publish_catalog
);

async fn alter_catalog<SM>(storage: SM)
where
    SM: StorageManager<TableId = u64, ColumnId = u64, IndexId = u64, RowId = u64>,
{
    for (n, finish) in ["commit", "rollback", "drop"].into_iter().enumerate() {
        let old_name = format!("old_{n}");
        let new_name = format!("new_{n}");
        let old_index = format!("old_ix_{n}");
        let new_index = format!("new_ix_{n}");
        let mut setup = storage.begin_transaction().await.unwrap();
        let f = create_fixture::<SM>(&mut setup, &old_name, &old_index).await;
        setup.commit().await.unwrap();
        let mut a = storage.begin_transaction().await.unwrap();
        let mut waiting = Box::pin(storage.begin_transaction());
        assert!(poll(waiting.as_mut()).is_pending());
        a.alter_table(
            f.table,
            TableAlteration::Rename {
                name: new_name.clone(),
            },
        )
        .await
        .unwrap();
        a.alter_table(
            f.table,
            TableAlteration::RenameColumn {
                column_id: f.columns[1],
                name: "amount".into(),
            },
        )
        .await
        .unwrap();
        a.drop_index(f.index).await.unwrap();
        a.update(f.table, &[(f.rows[0], &[Value::Int(1), Value::Int(30)])])
            .await
            .unwrap();
        let new_id = a
            .create_index(CreateIndex {
                table_id: f.table,
                name: new_index.clone(),
                columns: vec![f.columns[1]],
                is_unique: true,
                access: IndexAccess::Ordered,
            })
            .await
            .unwrap();
        a.create_constraint(
            f.table,
            CreateConstraint {
                name: "unique_amount".into(),
                kind: ConstraintKind::Unique {
                    columns: vec![f.columns[1]],
                },
            },
        )
        .await
        .unwrap();
        assert!(poll(waiting.as_mut()).is_pending());
        match finish {
            "commit" => a.commit().await.unwrap(),
            "rollback" => a.rollback().unwrap(),
            _ => drop(a),
        }
        let mut b = ready(waiting).unwrap();
        let committed = finish == "commit";
        let (visible, absent, index_name, index_id, value) = if committed {
            (&new_name, &old_name, &new_index, new_id, 30)
        } else {
            (&old_name, &new_name, &old_index, f.index, 10)
        };
        assert!(
            matches!(b.resolve_relation(visible).await.unwrap(), Some(RelationId::Table(id)) if id==f.table)
        );
        assert!(b.resolve_relation(absent).await.unwrap().is_none());
        let definition = b.get_table(f.table).await.unwrap().unwrap();
        assert_eq!(definition.name, *visible);
        assert_eq!(definition.columns[1].id, f.columns[1]);
        assert_eq!(
            definition.columns[1].spec.name,
            if committed { "amount" } else { "value" }
        );
        assert_eq!(definition.constraints.len(), if committed { 2 } else { 1 });
        assert_eq!(definition.indexes.len(), 1);
        assert_eq!(b.resolve_index(index_name).await.unwrap(), Some(index_id));
        let absent_index = if committed { &old_index } else { &new_index };
        assert!(b.resolve_index(absent_index).await.unwrap().is_none());
        assert_eq!(definition.indexes[0].columns.as_ref(), &[f.columns[1]]);
        let mut found = b
            .lookup(
                index_id,
                IndexSearch::Exact {
                    key: vec![Value::Int(value)],
                },
            )
            .await
            .unwrap();
        let row = found.next().await.unwrap().unwrap();
        assert_eq!(row.row_id, f.rows[0]);
        assert_eq!(row.values, vec![Value::Int(1), Value::Int(value)]);
        assert!(found.next().await.is_none());
        drop(found);
        assert_eq!(
            storage_rows::<SM>(b.scan(f.table).await.unwrap()).await,
            ints(&[[1, value], [2, 20]])
        );
        assert!(matches!(
            b.insert(f.table, &[&[Value::Int(3), Value::Int(value)]])
                .await,
            Err(local_engine::storage::StorageError::ConstraintViolation(_))
        ));
        let mut c = Box::pin(storage.begin_transaction());
        assert!(poll(c.as_mut()).is_pending());
        b.drop_table(f.table).await.unwrap();
        assert!(
            poll(c.as_mut()).is_pending(),
            "drop must publish its owned indexes with the table"
        );
        b.commit().await.unwrap();
        let c = ready(c).unwrap();
        for name in [&old_name, &new_name] {
            assert!(c.resolve_relation(name).await.unwrap().is_none());
        }
        for name in [&old_index, &new_index] {
            assert!(c.resolve_index(name).await.unwrap().is_none());
        }
        assert!(c.get_table(f.table).await.unwrap().is_none());
        assert!(c.get_index(index_id).await.unwrap().is_none());
        c.rollback().unwrap();
    }
}
shared_test!(
    test_renames_constraints_index_replacement_and_drop_are_atomic,
    alter_catalog
);

async fn snapshot_cursors<SM>(storage: SM)
where
    SM: StorageManager<TableId = u64, ColumnId = u64, IndexId = u64, RowId = u64>,
{
    let mut setup = storage.begin_transaction().await.unwrap();
    let f = create_fixture::<SM>(&mut setup, "t", "old_index").await;
    setup.commit().await.unwrap();
    let a = storage.begin_transaction().await.unwrap();
    let old_scan = a.scan(f.table).await.unwrap();
    let old_lookup = a
        .lookup(
            f.index,
            IndexSearch::Exact {
                key: vec![Value::Int(10)],
            },
        )
        .await
        .unwrap();
    a.commit().await.unwrap();
    let mut b = ready(storage.begin_transaction()).unwrap();
    b.update(f.table, &[(f.rows[0], &[Value::Int(1), Value::Int(30)])])
        .await
        .unwrap();
    b.alter_table(
        f.table,
        TableAlteration::RenameColumn {
            column_id: f.columns[1],
            name: "amount".into(),
        },
    )
    .await
    .unwrap();
    b.alter_table(
        f.table,
        TableAlteration::Rename {
            name: "renamed".into(),
        },
    )
    .await
    .unwrap();
    b.drop_index(f.index).await.unwrap();
    let index = b
        .create_index(CreateIndex {
            table_id: f.table,
            name: "new_index".into(),
            columns: vec![f.columns[1]],
            is_unique: true,
            access: IndexAccess::Ordered,
        })
        .await
        .unwrap();
    b.commit().await.unwrap();
    let mut c = ready(storage.begin_transaction()).unwrap();
    assert_eq!(
        storage_rows::<SM>(
            c.lookup(
                index,
                IndexSearch::Exact {
                    key: vec![Value::Int(30)]
                }
            )
            .await
            .unwrap()
        )
        .await,
        ints(&[[1, 30]])
    );
    assert_eq!(
        storage_rows::<SM>(c.scan(f.table).await.unwrap()).await,
        ints(&[[1, 30], [2, 20]])
    );
    c.drop_table(f.table).await.unwrap();
    c.commit().await.unwrap();
    let d = ready(storage.begin_transaction()).unwrap();
    assert!(d.resolve_relation("renamed").await.unwrap().is_none());
    assert!(d.resolve_index("new_index").await.unwrap().is_none());
    d.rollback().unwrap();
    let old = old_scan
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(old.iter().all(|row| row.columns[1].spec.name == "value"));
    let mut values = old.into_iter().map(|row| row.values).collect::<Vec<_>>();
    values.sort_by_key(|row| match row[0] {
        Value::Int(id) => id,
        _ => panic!(),
    });
    assert_eq!(values, ints(&[[1, 10], [2, 20]]));
    assert_eq!(storage_rows::<SM>(old_lookup).await, ints(&[[1, 10]]));
}
shared_test!(
    test_storage_snapshots_survive_later_writes_and_table_drop,
    snapshot_cursors
);

#[derive(Default)]
struct Notified(AtomicUsize);
impl ArcWake for Notified {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Ordering::SeqCst);
    }
}

async fn cancelled_waiter<SM: StorageManager>(storage: SM) {
    let client = Client::new(LocalEngine::new(storage));
    let mut a = client.connect().await.unwrap();
    setup(&mut a).await;
    for finish in ["commit", "rollback", "drop"] {
        a.execute("UPDATE accounts SET balance=100 WHERE id=1", &[])
            .await
            .unwrap();
        let mut b = client.connect().await.unwrap();
        let mut c = client.connect().await.unwrap();
        let mut d = client.connect().await.unwrap();
        let mut owner = a.begin_transaction().await.unwrap();
        owner
            .execute("UPDATE accounts SET balance=110 WHERE id=1", &[])
            .await
            .unwrap();
        let mut cancelled = Box::pin(b.begin_transaction());
        assert!(poll(cancelled.as_mut()).is_pending());
        let cn = Arc::new(Notified::default());
        let dn = Arc::new(Notified::default());
        let cw = waker(cn.clone());
        let dw = waker(dn.clone());
        let mut c_wait = Box::pin(c.begin_transaction());
        let mut d_wait = Box::pin(d.execute("SELECT id,balance FROM accounts WHERE id=1", &[]));
        assert!(
            c_wait
                .as_mut()
                .poll(&mut Context::from_waker(&cw))
                .is_pending()
        );
        assert!(
            d_wait
                .as_mut()
                .poll(&mut Context::from_waker(&dw))
                .is_pending()
        );
        drop(cancelled);
        assert!(matches!(
            ready(b.execute("SELECT 1", &[])),
            Err(ExecutionError::ConnectionLost(_))
        ));
        assert!(
            c_wait
                .as_mut()
                .poll(&mut Context::from_waker(&cw))
                .is_pending()
        );
        assert!(
            d_wait
                .as_mut()
                .poll(&mut Context::from_waker(&dw))
                .is_pending()
        );
        match finish {
            "commit" => owner.commit().await.unwrap(),
            "rollback" => owner.rollback().await.unwrap(),
            _ => drop(owner),
        }
        assert!(
            cn.0.load(Ordering::SeqCst) + dn.0.load(Ordering::SeqCst) > 0,
            "release must notify a surviving waiter"
        );
        let base = if finish == "commit" { 110 } else { 100 };
        // Record which survivor actually acquires first; never require FIFO.
        let (observed, expected) = match poll(c_wait.as_mut()) {
            Poll::Ready(Ok(mut tx)) => {
                drop(c_wait);
                assert!(poll(d_wait.as_mut()).is_pending());
                assert_eq!(
                    query(&mut tx, "SELECT id,balance FROM accounts WHERE id=1").await,
                    ints(&[[1, base]])
                );
                tx.execute("UPDATE accounts SET balance=balance+1 WHERE id=1", &[])
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                (ready(d_wait), base + 1)
            }
            Poll::Pending => {
                let observed = ready(d_wait);
                let mut tx = ready(c_wait).unwrap();
                assert_eq!(
                    query(&mut tx, "SELECT id,balance FROM accounts WHERE id=1").await,
                    ints(&[[1, base]])
                );
                tx.execute("UPDATE accounts SET balance=balance+1 WHERE id=1", &[])
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                (observed, base)
            }
            Poll::Ready(Err(e)) => panic!("surviving waiter failed: {e}"),
        };
        let ResultSet::Rows(rows) = observed.unwrap() else {
            panic!()
        };
        assert_eq!(read_rows(rows).await, ints(&[[1, expected]]));
        assert_eq!(
            query(&mut a, "SELECT id,balance FROM accounts WHERE id=1").await,
            ints(&[[1, base + 1]])
        );
        // Retrying cancelled startup uses a fresh session and its current committed state.
        let mut retry = client.connect().await.unwrap();
        assert_eq!(
            query(&mut retry, "SELECT id,balance FROM accounts WHERE id=1").await,
            ints(&[[1, base + 1]])
        );
    }
}
shared_test!(
    test_cancelling_one_waiter_preserves_other_sessions_progress,
    cancelled_waiter
);

async fn independent_managers<SM: StorageManager>(first: SM, second: SM) {
    let first = Client::new(LocalEngine::new(first));
    let second = Client::new(LocalEngine::new(second));
    let mut a = first.connect().await.unwrap();
    let mut b = second.connect().await.unwrap();
    setup(&mut a).await;
    setup(&mut b).await; // Identical relation/index names are local to each database.
    let mut one = a.begin_transaction().await.unwrap();
    one.execute("UPDATE accounts SET balance=11 WHERE id=1", &[])
        .await
        .unwrap();
    let mut two = ready(b.begin_transaction()).unwrap();
    assert_eq!(
        query(&mut two, "SELECT id,balance FROM accounts WHERE id=1").await,
        ints(&[[1, 100]])
    );
    two.execute("UPDATE accounts SET balance=777 WHERE id=1", &[])
        .await
        .unwrap();
    two.commit().await.unwrap();
    assert_eq!(
        query(&mut one, "SELECT id,balance FROM accounts WHERE id=1").await,
        ints(&[[1, 11]])
    );
    one.commit().await.unwrap();
    assert_eq!(
        query(&mut a, "SELECT id,balance FROM accounts WHERE id=1").await,
        ints(&[[1, 11]])
    );
    assert_eq!(
        query(&mut b, "SELECT id,balance FROM accounts WHERE id=1").await,
        ints(&[[1, 777]])
    );
}
#[test]
fn test_different_databases_have_independent_exclusion_and_catalogs() {
    block_on(async {
        independent_managers(SerialStorageManager::new(), SerialStorageManager::new()).await;
        let dir = Temp::new();
        let second = dir.0.join("second.db");
        independent_managers(dir.storage(), FileStorageManager::create(&second).unwrap()).await;
        dir.assert_reopen();
        drop(FileStorageManager::open(&second).unwrap());
    });
}

#[test]
fn test_cloned_file_managers_share_exclusion_across_engines() {
    block_on(async {
        let dir = Temp::new();
        let storage = dir.storage();
        let first = Client::new(LocalEngine::new(storage.clone()));
        let second = Client::new(LocalEngine::new(storage));
        let mut a = first.connect().await.unwrap();
        let mut b = second.connect().await.unwrap();
        setup(&mut a).await;
        let mut tx = a.begin_transaction().await.unwrap();
        tx.execute("UPDATE accounts SET balance=111 WHERE id=1", &[])
            .await
            .unwrap();
        let mut query = Box::pin(b.execute("SELECT id,balance FROM accounts WHERE id=1", &[]));
        assert!(poll(query.as_mut()).is_pending());
        assert!(
            matches!(FileStorageManager::open(dir.file()),Err(e) if e.kind()==io::ErrorKind::WouldBlock)
        );
        tx.commit().await.unwrap();
        let ResultSet::Rows(rows) = ready(query).unwrap() else {
            panic!()
        };
        assert_eq!(read_rows(rows).await, ints(&[[1, 111]]));
        drop(a);
        drop(b);
        drop(first);
        drop(second);
        dir.assert_reopen();
    });
}

async fn cross_thread_sessions<SM: StorageManager>(storage: SM) {
    let engine = LocalEngine::new(storage);
    let mut a = engine.connect().await.unwrap();
    setup(&mut a).await;
    let mut owner = a.begin_transaction().await.unwrap();
    owner
        .execute("UPDATE accounts SET balance=110 WHERE id=1", &[])
        .await
        .unwrap();
    std::thread::scope(|scope| {
        let shared = &engine;
        let (pending_tx, pending_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let worker = scope.spawn(move || {
            let mut b = ready(shared.connect()).unwrap();
            let mut update =
                Box::pin(b.execute("UPDATE accounts SET balance=balance+20 WHERE id=1", &[]));
            assert!(poll(update.as_mut()).is_pending());
            pending_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            affected(ready(update));
            assert_eq!(
                ready(query(&mut b, "SELECT id,balance FROM accounts WHERE id=1")),
                ints(&[[1, 130]])
            );
        });
        pending_rx.recv().unwrap(); // Worker has actually polled while the owner holds exclusion.
        assert_eq!(
            ready(query(
                &mut owner,
                "SELECT id,balance FROM accounts WHERE id=1"
            )),
            ints(&[[1, 110]])
        );
        ready(owner.commit()).unwrap();
        release_tx.send(()).unwrap();
        worker.join().unwrap();
    });
    assert_eq!(
        query(&mut a, "SELECT id,balance FROM accounts WHERE id=1").await,
        ints(&[[1, 130]])
    );
}
shared_test!(
    test_sessions_on_different_threads_share_the_serial_schedule,
    cross_thread_sessions
);
