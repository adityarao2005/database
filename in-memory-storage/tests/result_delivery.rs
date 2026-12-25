use engine::{
    Client,
    connection::Executable,
    helpers::{Column, DataType, ResultSet, RowSet, Value},
};
use futures::{StreamExt, executor::block_on};
use in_memory_storage::serial::SerialStorageManager;
use local_engine::LocalEngine;

async fn query(connection: &mut impl Executable, sql: &str, values: &[Value]) -> RowSet {
    let ResultSet::Rows(rows) = connection.execute(sql, values).await.unwrap() else {
        panic!("expected rows");
    };
    rows
}
async fn collect(rows: RowSet) -> Vec<Vec<Value>> {
    rows.collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn test_empty_result_metadata_wildcards_aliases_and_expression_types() {
    block_on(async {
        let client = Client::new(LocalEngine::new(SerialStorageManager::new()));
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (id INT, name VARCHAR(20))", &[])
            .await
            .unwrap();
        for suffix in ["WHERE FALSE", "LIMIT 0", "WHERE id = 99"] {
            let rows = query(
                &mut connection,
                &format!("SELECT x.*, x.id AS key, id + 1, NULL AS unknown FROM t x {suffix}"),
                &[],
            )
            .await;
            assert_eq!(
                rows.columns(),
                &[
                    Column {
                        name: "id".into(),
                        data_type: DataType::Int
                    },
                    Column {
                        name: "name".into(),
                        data_type: DataType::Varchar { max_length: 20 }
                    },
                    Column {
                        name: "key".into(),
                        data_type: DataType::Int
                    },
                    Column {
                        name: "expr4".into(),
                        data_type: DataType::Int
                    },
                    Column {
                        name: "unknown".into(),
                        data_type: DataType::Null
                    },
                ]
            );
            assert!(collect(rows).await.is_empty());
        }
        let rows = query(
            &mut connection,
            "SELECT 1 AS same, TRUE AS same, ? AS parameter WHERE FALSE",
            &[Value::Float(1.0)],
        )
        .await;
        assert_eq!(
            rows.columns()
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            ["same", "same", "parameter"]
        );
        assert_eq!(rows.columns()[2].data_type, DataType::Float);
        assert!(collect(rows).await.is_empty());
    });
}

#[test]
fn test_large_unordered_and_external_sort_results() {
    block_on(async {
        let client = Client::new(LocalEngine::new(SerialStorageManager::new()));
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (a INT, b INT)", &[])
            .await
            .unwrap();
        let tuples = (0..2049)
            .map(|n| {
                format!(
                    "({}, {n})",
                    if n % 13 == 0 {
                        "NULL".into()
                    } else {
                        (n % 7).to_string()
                    }
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        connection
            .execute(&format!("INSERT INTO t VALUES {tuples}"), &[])
            .await
            .unwrap();
        let mut unordered = collect(query(&mut connection, "SELECT b FROM t", &[]).await).await;
        // SQL without ORDER BY has no contractual ordering.
        unordered.sort_by_key(|row| match row[0] {
            Value::Int(n) => n,
            _ => panic!("integer expected"),
        });
        assert_eq!(
            unordered,
            (0..2049).map(|n| vec![Value::Int(n)]).collect::<Vec<_>>()
        );
        let actual = collect(
            query(
                &mut connection,
                "SELECT a, b FROM t ORDER BY a DESC NULLS FIRST, b ASC LIMIT 400 OFFSET 3",
                &[],
            )
            .await,
        )
        .await;
        let mut expected = (0..2049)
            .map(|n| (if n % 13 == 0 { None } else { Some(n % 7) }, n))
            .collect::<Vec<_>>();
        expected.sort_by(|(a, b), (c, d)| match (a, c) {
            (None, None) => b.cmp(d),
            (None, _) => std::cmp::Ordering::Less,
            (_, None) => std::cmp::Ordering::Greater,
            _ => c.cmp(a).then(b.cmp(d)),
        });
        let expected = expected
            .into_iter()
            .skip(3)
            .take(400)
            .map(|(a, b)| vec![a.map(Value::Int).unwrap_or(Value::Null), Value::Int(b)])
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    });
}

#[test]
fn test_abandonment_session_reuse_and_result_outliving_connection() {
    block_on(async {
        let client = Client::new(LocalEngine::new(SerialStorageManager::new()));
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (id INT)", &[])
            .await
            .unwrap();
        connection
            .execute("INSERT INTO t VALUES (1), (2), (3)", &[])
            .await
            .unwrap();
        let mut abandoned = query(&mut connection, "SELECT * FROM t", &[]).await;
        abandoned.close();
        assert!(abandoned.next().await.is_none());
        let rows = query(&mut connection, "SELECT * FROM t ORDER BY id", &[]).await;
        connection.execute("DELETE FROM t", &[]).await.unwrap();
        drop(connection);
        drop(client);
        assert_eq!(
            collect(rows).await,
            vec![
                vec![Value::Int(1)],
                vec![Value::Int(2)],
                vec![Value::Int(3)]
            ]
        );
    });
}

#[test]
fn test_explicit_transaction_can_finish_with_live_results() {
    block_on(async {
        let client = Client::new(LocalEngine::new(SerialStorageManager::new()));
        let mut connection = client.connect().await.unwrap();
        let mut tx = connection.begin_transaction().await.unwrap();
        tx.execute("CREATE TABLE t (id INT)", &[]).await.unwrap();
        tx.execute("INSERT INTO t VALUES (4)", &[]).await.unwrap();
        let rows = query(&mut tx, "SELECT id AS key FROM t", &[]).await;
        tx.rollback().await.unwrap();
        assert_eq!(rows.columns()[0].name, "key");
        assert_eq!(collect(rows).await, vec![vec![Value::Int(4)]]);
        assert_eq!(
            collect(query(&mut connection, "SELECT 8", &[]).await).await,
            vec![vec![Value::Int(8)]]
        );
    });
}
