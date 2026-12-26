//! #33: recover rows, keys and index definitions as one catalog publication.
use super::*;
use engine::{Client, connection::Executable, helpers::ResultSet};
use futures::FutureExt;
use local_engine::{
    LocalEngine,
    storage::{
        catalog::RelationId,
        rows::{IndexSearch, RowStream},
        schema::{CreateIndex, IndexAccess, TableAlteration},
    },
};
use std::{collections::BTreeMap, ops::Bound, path::Path};

type Rows = BTreeMap<u64, Vec<Value>>;
const EXIT: i32 = 88;

#[derive(Clone, Copy, Debug)]
enum Case {
    DuringRows,
    Staged,
    TornPrivate,
    BeforeRoot,
    TornRoot,
    RootWritten,
    RootSynced,
    Commit,
    Rollback,
    Drop,
    WriteError,
    BeforeRootError,
    AfterRootError,
}
impl Case {
    const CRASHES: [Self; 8] = [
        Self::DuringRows,
        Self::Staged,
        Self::TornPrivate,
        Self::BeforeRoot,
        Self::TornRoot,
        Self::RootWritten,
        Self::RootSynced,
        Self::Commit,
    ];
    const CLEANUP: [Self; 5] = [
        Self::Rollback,
        Self::Drop,
        Self::WriteError,
        Self::BeforeRootError,
        Self::AfterRootError,
    ];
    fn parse(value: &str) -> Self {
        Self::CRASHES
            .into_iter()
            .chain(Self::CLEANUP)
            .find(|case| format!("{case:?}") == value)
            .expect("known recovery case")
    }
    fn fault(self) -> u8 {
        match self {
            Self::TornPrivate => 8,
            Self::BeforeRoot => 4,
            Self::TornRoot => 5,
            Self::RootWritten => 6,
            Self::RootSynced => 7,
            Self::WriteError => 1,
            Self::BeforeRootError => 2,
            Self::AfterRootError => 3,
            _ => 0,
        }
    }
    fn assert_version(self, updated: bool, frames: usize) {
        match self {
            Self::Commit | Self::RootSynced => assert!(
                updated,
                "{self:?}, cache={frames}: synced commit must survive"
            ),
            Self::RootWritten | Self::AfterRootError => {} // Confirmation was lost: either complete generation is permitted.
            _ => assert!(
                !updated,
                "{self:?}, cache={frames}: private changes must not publish"
            ),
        }
    }
}

#[derive(Clone, Copy)]
struct Fixture {
    table: u64,
    primary: u64,
    old_unique: u64,
    group_index: u64,
    code_index: u64,
    exact_index: u64,
    obsolete: u64,
    obsolete_index: u64,
}
fn exact_name() -> String {
    format!("exact_{}", "x".repeat(PAGE_SIZE))
}
fn payload(label: &str) -> Value {
    Value::String(format!("{label}:{}", "x".repeat(PAGE_SIZE * 2)))
}
fn tuple(id: i64, group: i64, code: Option<i64>, label: &str) -> Vec<Value> {
    vec![
        Value::Int(id),
        Value::Int(group),
        code.map_or(Value::Null, Value::Int),
        payload(label),
    ]
}
fn expected(updated: bool) -> Rows {
    let rows = if updated {
        vec![
            tuple(1, 3, Some(11), "updated-one"),
            tuple(3, 2, None, "old-three"),
            tuple(4, 2, None, "old-four"),
            tuple(5, 1, Some(50), "inserted-five"),
            tuple(6, 2, None, "inserted-six"),
        ]
    } else {
        vec![
            tuple(1, 1, Some(10), "old-one"),
            tuple(2, 1, Some(20), "old-two"),
            tuple(3, 2, None, "old-three"),
            tuple(4, 2, None, "old-four"),
        ]
    };
    rows.into_iter()
        .map(|row| {
            let Value::Int(id) = row[0] else { panic!() };
            (id as u64, row)
        })
        .collect()
}
async fn rows(stream: RowStream<FileStorageManager>) -> Rows {
    let mut output = Rows::new();
    for row in stream.collect::<Vec<_>>().await {
        let row = row.unwrap();
        assert!(
            output.insert(row.row_id, row.values).is_none(),
            "a cursor returned a duplicate row ID"
        );
    }
    output
}
fn same_rows(actual: &Rows, expected: &Rows) {
    assert_eq!(
        actual.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    for (id, value) in expected {
        assert!(
            actual[id] == *value,
            "row {id} has different values/payload"
        );
    }
}
async fn lookup_matches(
    tx: &FileTransaction,
    table: u64,
    index: u64,
    search: IndexSearch,
    predicate: impl Fn(&[Value]) -> bool,
) {
    // Derive each expected candidate set independently from a physical table scan.
    let expected = rows(tx.scan(table).await.unwrap())
        .await
        .into_iter()
        .filter(|(_, row)| predicate(row))
        .collect::<Rows>();
    let actual = rows(tx.lookup(index, search).await.unwrap()).await;
    same_rows(&actual, &expected);
}
async fn make_index(
    tx: &mut FileTransaction,
    table: u64,
    name: String,
    columns: Vec<u64>,
    unique: bool,
    access: IndexAccess,
) -> u64 {
    tx.create_index(CreateIndex {
        table_id: table,
        name,
        columns,
        is_unique: unique,
        access,
    })
    .await
    .unwrap()
}
async fn auxiliary(tx: &mut FileTransaction, name: &str) -> (u64, u64) {
    let table = tx
        .create_table(CreateTable {
            name: name.into(),
            columns: vec![
                ColumnSpec {
                    name: "id".into(),
                    data_type: DataType::Int,
                    is_nullable: false,
                },
                ColumnSpec {
                    name: "message".into(),
                    data_type: DataType::Varchar { max_length: 16384 },
                    is_nullable: false,
                },
            ],
        })
        .await
        .unwrap();
    tx.create_constraint(
        table,
        CreateConstraint {
            name: "pk".into(),
            kind: ConstraintKind::PrimaryKey { columns: vec![1] },
        },
    )
    .await
    .unwrap();
    let message = [Value::Int(1), payload(name)];
    tx.insert(table, &[&message]).await.unwrap();
    let index = make_index(
        tx,
        table,
        format!("{name}_id"),
        vec![1],
        true,
        IndexAccess::Ordered,
    )
    .await;
    (table, index)
}
async fn fixture(manager: &FileStorageManager) -> Fixture {
    let mut tx = manager.begin_transaction().await.unwrap();
    let table = tx
        .create_table(CreateTable {
            name: "accounts".into(),
            columns: vec![
                ColumnSpec {
                    name: "id".into(),
                    data_type: DataType::Int,
                    is_nullable: false,
                },
                ColumnSpec {
                    name: "group_id".into(),
                    data_type: DataType::Int,
                    is_nullable: false,
                },
                ColumnSpec {
                    name: "code".into(),
                    data_type: DataType::Int,
                    is_nullable: true,
                },
                ColumnSpec {
                    name: "payload".into(),
                    data_type: DataType::Varchar { max_length: 16384 },
                    is_nullable: false,
                },
            ],
        })
        .await
        .unwrap();
    let primary = tx
        .create_constraint(
            table,
            CreateConstraint {
                name: "pk".into(),
                kind: ConstraintKind::PrimaryKey { columns: vec![1] },
            },
        )
        .await
        .unwrap();
    let old_unique = tx
        .create_constraint(
            table,
            CreateConstraint {
                name: "uq_code".into(),
                kind: ConstraintKind::Unique { columns: vec![3] },
            },
        )
        .await
        .unwrap();
    let batch = expected(false).into_values().collect::<Vec<_>>();
    assert_eq!(
        tx.insert(table, &batch.iter().map(Vec::as_slice).collect::<Vec<_>>())
            .await
            .unwrap(),
        vec![1, 2, 3, 4]
    );
    let group_index = make_index(
        &mut tx,
        table,
        "by_group_id".into(),
        vec![2, 1],
        false,
        IndexAccess::Ordered,
    )
    .await;
    let code_index = make_index(
        &mut tx,
        table,
        "unique_code".into(),
        vec![3],
        true,
        IndexAccess::Ordered,
    )
    .await;
    let exact_index = make_index(
        &mut tx,
        table,
        exact_name(),
        vec![1],
        false,
        IndexAccess::Exact,
    )
    .await;
    let (obsolete, obsolete_index) = auxiliary(&mut tx, "obsolete").await;
    // Both catalog chains and row blobs span multiple pages, even with one frame.
    assert!(codec::encode_catalog(&tx.catalog).unwrap().len() > PAGE_SIZE);
    tx.commit().await.unwrap();
    Fixture {
        table,
        primary,
        old_unique,
        group_index,
        code_index,
        exact_index,
        obsolete,
        obsolete_index,
    }
}
async fn read_fixture(tx: &FileTransaction) -> Fixture {
    let Some(RelationId::Table(table)) = tx.resolve_relation("accounts").await.unwrap() else {
        panic!("baseline accounts missing")
    };
    let metadata = tx.get_table(table).await.unwrap().unwrap();
    let Some(RelationId::Table(obsolete)) = tx.resolve_relation("obsolete").await.unwrap() else {
        panic!()
    };
    Fixture {
        table,
        primary: metadata
            .constraints
            .iter()
            .find(|key| key.name == "pk")
            .unwrap()
            .id,
        old_unique: metadata
            .constraints
            .iter()
            .find(|key| key.name == "uq_code")
            .unwrap()
            .id,
        group_index: tx.resolve_index("by_group_id").await.unwrap().unwrap(),
        code_index: tx.resolve_index("unique_code").await.unwrap().unwrap(),
        exact_index: tx.resolve_index(&exact_name()).await.unwrap().unwrap(),
        obsolete,
        obsolete_index: tx.resolve_index("obsolete_id").await.unwrap().unwrap(),
    }
}
async fn rewrite(manager: &FileStorageManager, tx: &mut FileTransaction, f: Fixture, case: Case) {
    tx.alter_table(
        f.table,
        TableAlteration::Rename {
            name: "ledger".into(),
        },
    )
    .await
    .unwrap();
    tx.alter_table(
        f.table,
        TableAlteration::RenameColumn {
            column_id: 2,
            name: "bucket".into(),
        },
    )
    .await
    .unwrap();
    tx.drop_index(f.group_index).await.unwrap();
    tx.drop_constraint(f.table, f.old_unique).await.unwrap();
    tx.drop_table(f.obsolete).await.unwrap();
    if matches!(case, Case::DuringRows) {
        manager.pool.lock().unwrap().fault = 8;
    }
    let changed = tuple(1, 3, Some(11), "updated-one");
    tx.update(f.table, &[(1, &changed)]).await.unwrap();
    tx.delete(f.table, &[2]).await.unwrap();
    let five = tuple(5, 1, Some(50), "inserted-five");
    let six = tuple(6, 2, None, "inserted-six");
    assert_eq!(
        tx.insert(f.table, &[&five, &six]).await.unwrap(),
        vec![5, 6]
    );
    let constraint = tx
        .create_constraint(
            f.table,
            CreateConstraint {
                name: "uq_payload".into(),
                kind: ConstraintKind::Unique { columns: vec![4] },
            },
        )
        .await
        .unwrap();
    assert!(constraint > f.old_unique);
    let index = make_index(
        tx,
        f.table,
        "ledger_bucket_id".into(),
        vec![2, 1],
        false,
        IndexAccess::Ordered,
    )
    .await;
    assert_eq!(index, f.obsolete_index + 1);
    let (table, index) = auxiliary(tx, "audit").await;
    assert_eq!(table, f.obsolete + 1);
    assert_eq!(index, f.obsolete_index + 2);
    assert!(codec::encode_catalog(&tx.catalog).unwrap().len() > PAGE_SIZE);
}

#[test]
fn test_combined_recovery_child() {
    let Ok(path) = std::env::var("DATABASE_INDEX_RECOVERY_PATH") else {
        return;
    };
    let case = Case::parse(&std::env::var("DATABASE_INDEX_RECOVERY_CASE").unwrap());
    let frames = std::env::var("DATABASE_INDEX_RECOVERY_FRAMES")
        .unwrap()
        .parse()
        .unwrap();
    block_on(async {
        let manager = FileStorageManager::open_with_options(
            path,
            FileStorageOptions {
                buffer_pages: frames,
            },
        )
        .unwrap();
        let mut tx = manager.begin_transaction().await.unwrap();
        let f = read_fixture(&tx).await;
        rewrite(&manager, &mut tx, f, case).await;
        match case {
            Case::DuringRows => panic!("partial row write hook was not reached"),
            Case::Staged => std::process::exit(EXIT),
            Case::Rollback => tx.rollback().unwrap(),
            Case::Drop => drop(tx),
            Case::Commit => tx.commit().await.unwrap(),
            Case::WriteError | Case::BeforeRootError | Case::AfterRootError => {
                manager.pool.lock().unwrap().fault = case.fault();
                assert!(tx.commit().await.is_err());
                assert!(
                    matches!(manager.begin_transaction().now_or_never(), Some(Err(_))),
                    "a failed commit must release exclusion and reject reuse immediately"
                );
            }
            _ => {
                manager.pool.lock().unwrap().fault = case.fault();
                tx.commit().await.unwrap();
                panic!("commit interruption hook was not reached: {case:?}");
            }
        }
        // Drop/rollback/error cases are explicit; no manager destructor cleans up here.
        std::process::exit(EXIT);
    });
}
fn crash(path: &Path, frames: usize, case: Case) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tests::recovery::test_combined_recovery_child"])
        .env("DATABASE_INDEX_RECOVERY_PATH", path)
        .env("DATABASE_INDEX_RECOVERY_CASE", format!("{case:?}"))
        .env("DATABASE_INDEX_RECOVERY_FRAMES", frames.to_string())
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(EXIT),
        "{case:?}, cache={frames}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn verify_state(manager: &FileStorageManager, f: Fixture) -> bool {
    let tx = manager.begin_transaction().await.unwrap();
    let updated = match (
        tx.resolve_relation("accounts").await.unwrap(),
        tx.resolve_relation("ledger").await.unwrap(),
    ) {
        (Some(RelationId::Table(id)), None) if id == f.table => false,
        (None, Some(RelationId::Table(id))) if id == f.table => true,
        _ => panic!("table rename recovered a partial/invalid catalog"),
    };
    let table = tx.get_table(f.table).await.unwrap().unwrap();
    assert_eq!(table.name, if updated { "ledger" } else { "accounts" });
    assert_eq!(
        table.columns.iter().map(|c| c.id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(
        table.columns[1].spec.name,
        if updated { "bucket" } else { "group_id" }
    );
    assert_eq!(table.constraints.len(), 2);
    assert!(table.constraints.iter().any(|c| c.id == f.primary
        && c.name == "pk"
        && matches!(&c.kind,ConstraintKind::PrimaryKey { columns } if columns==&vec![1])));
    let unique = table
        .constraints
        .iter()
        .find(|c| c.name == if updated { "uq_payload" } else { "uq_code" })
        .unwrap();
    assert_eq!(
        unique.id,
        if updated {
            f.old_unique + 1
        } else {
            f.old_unique
        }
    );
    assert!(
        matches!(&unique.kind,ConstraintKind::Unique { columns } if columns==&vec![if updated {4} else {3}])
    );
    let group_index = if updated {
        f.obsolete_index + 1
    } else {
        f.group_index
    };
    assert_eq!(
        tx.resolve_index(if updated {
            "ledger_bucket_id"
        } else {
            "by_group_id"
        })
        .await
        .unwrap(),
        Some(group_index)
    );
    assert!(
        tx.resolve_index(if updated {
            "by_group_id"
        } else {
            "ledger_bucket_id"
        })
        .await
        .unwrap()
        .is_none()
    );
    if updated {
        assert!(tx.get_index(f.group_index).await.unwrap().is_none());
    }
    let metadata = tx.get_index(group_index).await.unwrap().unwrap();
    assert_eq!(metadata.table_id, f.table);
    assert_eq!(metadata.columns.as_ref(), &[2, 1]);
    assert_eq!(metadata.access, IndexAccess::Ordered);
    assert!(!metadata.is_unique);
    assert_eq!(table.indexes.len(), 3);
    let code = tx.get_index(f.code_index).await.unwrap().unwrap();
    assert_eq!(code.table_id, f.table);
    assert_eq!(code.name, "unique_code");
    assert_eq!(code.columns.as_ref(), &[3]);
    assert!(code.is_unique);
    let exact = tx.get_index(f.exact_index).await.unwrap().unwrap();
    assert!(exact.name == exact_name());
    assert_eq!(exact.table_id, f.table);
    assert_eq!(exact.columns.as_ref(), &[1]);
    assert_eq!(exact.access, IndexAccess::Exact);
    let aux = if updated { f.obsolete + 1 } else { f.obsolete };
    let aux_index = if updated {
        f.obsolete_index + 2
    } else {
        f.obsolete_index
    };
    let aux_name = if updated { "audit" } else { "obsolete" };
    assert!(
        matches!(tx.resolve_relation(aux_name).await.unwrap(),Some(RelationId::Table(id)) if id==aux)
    );
    assert!(
        tx.resolve_relation(if updated { "obsolete" } else { "audit" })
            .await
            .unwrap()
            .is_none()
    );
    if updated {
        assert!(tx.get_table(f.obsolete).await.unwrap().is_none());
        assert!(tx.get_index(f.obsolete_index).await.unwrap().is_none());
    }
    let auxiliary = tx.get_table(aux).await.unwrap().unwrap();
    assert_eq!(auxiliary.constraints.len(), 1);
    assert_eq!(auxiliary.indexes.len(), 1);
    assert_eq!(
        tx.resolve_index(&format!("{aux_name}_id")).await.unwrap(),
        Some(aux_index)
    );
    let aux_rows = Rows::from([(1, vec![Value::Int(1), payload(aux_name)])]);
    same_rows(&rows(tx.scan(aux).await.unwrap()).await, &aux_rows);
    same_rows(
        &rows(
            tx.lookup(
                aux_index,
                IndexSearch::Exact {
                    key: vec![Value::Int(1)],
                },
            )
            .await
            .unwrap(),
        )
        .await,
        &aux_rows,
    );
    assert_eq!(
        tx.catalog.tables.keys().copied().collect::<Vec<_>>(),
        vec![f.table, aux]
    );
    let mut index_ids = vec![group_index, f.code_index, f.exact_index, aux_index];
    index_ids.sort_unstable();
    assert_eq!(
        tx.catalog.indexes.keys().copied().collect::<Vec<_>>(),
        index_ids
    );
    assert_eq!(tx.catalog.last_table, aux);
    assert_eq!(tx.catalog.last_index, aux_index);
    same_rows(
        &rows(tx.scan(f.table).await.unwrap()).await,
        &expected(updated),
    );
    for (group, id) in [
        (1, 1),
        (1, 2),
        (3, 1),
        (1, 5),
        (2, 3),
        (2, 4),
        (2, 6),
        (9, 99),
    ] {
        lookup_matches(
            &tx,
            f.table,
            group_index,
            IndexSearch::Exact {
                key: vec![Value::Int(group), Value::Int(id)],
            },
            |row| row[1] == Value::Int(group) && row[0] == Value::Int(id),
        )
        .await;
    }
    for id in 1..=6 {
        lookup_matches(
            &tx,
            f.table,
            f.exact_index,
            IndexSearch::Exact {
                key: vec![Value::Int(id)],
            },
            |row| row[0] == Value::Int(id),
        )
        .await;
    }
    for code in [10, 11, 20, 50, 99] {
        lookup_matches(
            &tx,
            f.table,
            f.code_index,
            IndexSearch::Exact {
                key: vec![Value::Int(code)],
            },
            |row| row[2] == Value::Int(code),
        )
        .await;
    }
    for group in 1..=3 {
        lookup_matches(
            &tx,
            f.table,
            group_index,
            IndexSearch::PrefixRange {
                prefix: vec![Value::Int(group)],
                lower: Bound::Excluded(Value::Int(2)),
                upper: Bound::Included(Value::Int(6)),
            },
            |row| row[1] == Value::Int(group) && matches!(row[0],Value::Int(id) if id>2 && id<=6),
        )
        .await;
    }
    lookup_matches(
        &tx,
        f.table,
        group_index,
        IndexSearch::PrefixRange {
            prefix: vec![],
            lower: Bound::Included(Value::Int(1)),
            upper: Bound::Excluded(Value::Int(3)),
        },
        |row| matches!(row[1],Value::Int(group) if (1..3).contains(&group)),
    )
    .await;
    tx.rollback().unwrap();
    updated
}
async fn sql_rows(session: &mut impl Executable, query: &str, params: &[Value]) -> Vec<Vec<Value>> {
    let ResultSet::Rows(rows) = session.execute(query, params).await.unwrap() else {
        panic!("SQL rows expected")
    };
    rows.collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap()
}
async fn verify_sql(manager: &FileStorageManager, updated: bool) {
    let client = Client::new(LocalEngine::new(manager.clone()));
    let mut session = client.connect().await.unwrap();
    let table = if updated { "ledger" } else { "accounts" };
    let group = if updated { "bucket" } else { "group_id" };
    let all = format!("SELECT id,{group},code,payload FROM {table} ORDER BY id");
    let actual = sql_rows(&mut session, &all, &[]).await;
    assert!(
        actual == expected(updated).into_values().collect::<Vec<_>>(),
        "SQL rows differ after recovery"
    );
    for code in [10, 11, 20, 50] {
        let indexed = format!("SELECT id FROM {table} WHERE code=? ORDER BY id");
        let scan = format!("SELECT id FROM {table} WHERE code+0=? ORDER BY id");
        assert_eq!(
            sql_rows(&mut session, &indexed, &[Value::Int(code)]).await,
            sql_rows(&mut session, &scan, &[Value::Int(code)]).await
        );
    }
    let indexed = format!("SELECT id FROM {table} WHERE {group}=? AND id>2 ORDER BY id");
    let scan = format!("SELECT id FROM {table} WHERE {group}+0=? AND id>2 ORDER BY id");
    for value in 1..=3 {
        assert_eq!(
            sql_rows(&mut session, &indexed, &[Value::Int(value)]).await,
            sql_rows(&mut session, &scan, &[Value::Int(value)]).await
        );
    }
    let nulls = sql_rows(
        &mut session,
        &format!("SELECT id FROM {table} WHERE code IS NULL ORDER BY id"),
        &[],
    )
    .await;
    assert_eq!(nulls.len(), if updated { 3 } else { 2 });
}
async fn verify_guarantees(manager: &FileStorageManager, f: Fixture, updated: bool) {
    let mut tx = manager.begin_transaction().await.unwrap();
    let before = expected(updated);
    let duplicate_id = tuple(1, 9, Some(99), "fresh-payload");
    assert!(matches!(
        tx.insert(f.table, &[&duplicate_id]).await,
        Err(StorageError::ConstraintViolation(_))
    ));
    let code = if updated { 11 } else { 10 };
    let duplicate_code = tuple(99, 9, Some(code), "fresh-payload");
    assert!(matches!(
        tx.insert(f.table, &[&duplicate_code]).await,
        Err(StorageError::ConstraintViolation(_))
    ));
    let bad_update = tuple(3, 2, Some(code), "fresh-payload");
    assert!(matches!(
        tx.update(f.table, &[(3, &bad_update)]).await,
        Err(StorageError::ConstraintViolation(_))
    ));
    let failed = tx
        .create_index(CreateIndex {
            table_id: f.table,
            name: "failed_unique".into(),
            columns: vec![2],
            is_unique: true,
            access: IndexAccess::Ordered,
        })
        .await;
    assert!(matches!(failed, Err(StorageError::ConstraintViolation(_))));
    assert!(tx.resolve_index("failed_unique").await.unwrap().is_none());
    assert_eq!(
        tx.catalog.last_index,
        if updated {
            f.obsolete_index + 2
        } else {
            f.obsolete_index
        }
    );
    same_rows(&rows(tx.scan(f.table).await.unwrap()).await, &before);
    lookup_matches(
        &tx,
        f.table,
        f.code_index,
        IndexSearch::Exact {
            key: vec![Value::Int(code)],
        },
        |row| row[2] == Value::Int(code),
    )
    .await;
    // Removing an independent index must leave its table key guarantees intact.
    tx.drop_index(f.exact_index).await.unwrap();
    assert!(matches!(
        tx.insert(f.table, &[&duplicate_id]).await,
        Err(StorageError::ConstraintViolation(_))
    ));
    tx.drop_index(f.code_index).await.unwrap();
    if updated {
        let duplicate_payload = tuple(99, 9, Some(99), "updated-one");
        assert!(matches!(
            tx.insert(f.table, &[&duplicate_payload]).await,
            Err(StorageError::ConstraintViolation(_))
        ));
    } else {
        assert!(matches!(
            tx.insert(f.table, &[&duplicate_code]).await,
            Err(StorageError::ConstraintViolation(_))
        ));
    }
    same_rows(&rows(tx.scan(f.table).await.unwrap()).await, &before);
    tx.rollback().unwrap();
}
async fn continue_writing(manager: &FileStorageManager, f: Fixture, updated: bool) -> (Rows, u64) {
    let mut tx = manager.begin_transaction().await.unwrap();
    let mut data = expected(updated);
    let changed = tuple(1, 4, Some(77), "continued-one");
    tx.update(f.table, &[(1, &changed)]).await.unwrap();
    data.insert(1, changed);
    tx.delete(f.table, &[4]).await.unwrap();
    data.remove(&4);
    let new = tuple(100, 4, None, "continued-insert");
    let id = tx.insert(f.table, &[&new]).await.unwrap()[0];
    assert_eq!(
        id,
        if updated { 7 } else { 5 },
        "failed candidates must not consume committed row IDs"
    );
    data.insert(id, new);
    let index = make_index(
        &mut tx,
        f.table,
        "continued_group".into(),
        vec![2],
        false,
        IndexAccess::Ordered,
    )
    .await;
    assert_eq!(
        index,
        if updated {
            f.obsolete_index + 3
        } else {
            f.obsolete_index + 1
        }
    );
    same_rows(&rows(tx.scan(f.table).await.unwrap()).await, &data);
    lookup_matches(
        &tx,
        f.table,
        f.code_index,
        IndexSearch::Exact {
            key: vec![Value::Int(77)],
        },
        |row| row[2] == Value::Int(77),
    )
    .await;
    tx.commit().await.unwrap();
    (data, index)
}
async fn run_case(case: Case, frames: usize) {
    let dir = Temp::new();
    let options = FileStorageOptions {
        buffer_pages: frames,
    };
    let manager = FileStorageManager::create_with_options(dir.file(), options).unwrap();
    let f = fixture(&manager).await;
    drop(manager);
    crash(&dir.file(), frames, case);
    let contents = std::fs::read(dir.file()).unwrap();
    let manager = FileStorageManager::open_with_options(dir.file(), options).unwrap();
    assert_eq!(
        std::fs::read(dir.file()).unwrap(),
        contents,
        "opening must not rewrite recovered files"
    );
    let updated = verify_state(&manager, f).await;
    case.assert_version(updated, frames);
    verify_sql(&manager, updated).await;
    assert_eq!(
        manager.buffer_pool_stats().unwrap().disk_writes,
        0,
        "recovery/index rebuilding must only read"
    );
    verify_guarantees(&manager, f, updated).await;
    let (data, new_index) = continue_writing(&manager, f, updated).await;
    drop(manager);
    // A second cold open checks that continued publication repaired the alternate root
    // and persisted row/index maintenance, rather than merely keeping it in RAM.
    let manager = FileStorageManager::open_with_options(dir.file(), options).unwrap();
    let tx = manager.begin_transaction().await.unwrap();
    same_rows(&rows(tx.scan(f.table).await.unwrap()).await, &data);
    assert_eq!(
        tx.resolve_index("continued_group").await.unwrap(),
        Some(new_index)
    );
    lookup_matches(
        &tx,
        f.table,
        new_index,
        IndexSearch::Exact {
            key: vec![Value::Int(4)],
        },
        |row| row[1] == Value::Int(4),
    )
    .await;
    for code in [10, 11, 20, 50, 77] {
        lookup_matches(
            &tx,
            f.table,
            f.code_index,
            IndexSearch::Exact {
                key: vec![Value::Int(code)],
            },
            |row| row[2] == Value::Int(code),
        )
        .await;
    }
    for id in [1, 2, 4, 100] {
        lookup_matches(
            &tx,
            f.table,
            f.exact_index,
            IndexSearch::Exact {
                key: vec![Value::Int(id)],
            },
            |row| row[0] == Value::Int(id),
        )
        .await;
    }
    tx.rollback().unwrap();
    let stats = manager.buffer_pool_stats().unwrap();
    assert!(stats.resident_pages <= frames);
    assert_eq!(stats.pinned_pages, 0);
}

#[test]
fn test_combined_crashes_recover_rows_keys_and_indexes_atomically() {
    block_on(async {
        for frames in [1, 2] {
            for case in Case::CRASHES {
                run_case(case, frames).await;
            }
        }
    });
}
#[test]
fn test_combined_rollback_drop_and_commit_errors_preserve_index_consistency() {
    block_on(async {
        for frames in [1, 2] {
            for case in Case::CLEANUP {
                run_case(case, frames).await;
            }
        }
    });
}
