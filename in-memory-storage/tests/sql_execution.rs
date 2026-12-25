use engine::{
    Client,
    connection::Executable,
    helpers::{
        ResultSet, Value,
        errors::{ExecutionError, TransactionError},
    },
};
use futures::{StreamExt, executor::block_on};
use in_memory_storage::serial::SerialStorageManager;
use local_engine::LocalEngine;

fn client() -> Client<LocalEngine<SerialStorageManager>> {
    Client::new(LocalEngine::new(SerialStorageManager::new()))
}

async fn rows(session: &mut impl Executable, sql: &str, parameters: &[Value]) -> Vec<Vec<Value>> {
    let ResultSet::Rows(mut rows) = session.execute(sql, parameters).await.unwrap() else {
        panic!("expected rows: {sql}")
    };
    let mut result = Vec::new();
    while let Some(row) = rows.next().await {
        result.push(row.unwrap());
    }
    result
}

async fn affected(session: &mut impl Executable, sql: &str, parameters: &[Value]) -> u64 {
    let ResultSet::DMLSuccess {
        affected_rows: Some(count),
    } = session.execute(sql, parameters).await.unwrap()
    else {
        panic!("expected affected rows: {sql}")
    };
    count
}

#[test]
fn test_client_executes_crud_and_persists_autocommit() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        assert!(matches!(
            connection
                .execute(
                    "CREATE TABLE users (id INT NOT NULL, name VARCHAR(40))",
                    &[]
                )
                .await,
            Ok(ResultSet::DDLSuccess)
        ));
        assert_eq!(
            affected(
                &mut connection,
                "INSERT INTO users (name, id) VALUES (?, ?), (?, ?)",
                &[
                    Value::String("Ada".into()),
                    Value::Int(1),
                    Value::String("Grace".into()),
                    Value::Int(2)
                ]
            )
            .await,
            2
        );
        assert_eq!(
            rows(
                &mut connection,
                "SELECT u.id, u.name AS label FROM users u WHERE u.id >= $1 ORDER BY label",
                &[Value::Int(1)]
            )
            .await,
            vec![
                vec![Value::Int(1), Value::String("Ada".into())],
                vec![Value::Int(2), Value::String("Grace".into())]
            ]
        );
        assert_eq!(
            affected(
                &mut connection,
                "UPDATE users SET name = ? WHERE id = ?",
                &[Value::String("Hopper".into()), Value::Int(2)]
            )
            .await,
            1
        );
        assert_eq!(
            affected(
                &mut connection,
                "DELETE FROM users WHERE id = $1",
                &[Value::Int(1)]
            )
            .await,
            1
        );
        assert_eq!(
            affected(&mut connection, "DELETE FROM users WHERE id = 99", &[]).await,
            0
        );
        assert_eq!(
            affected(
                &mut connection,
                "UPDATE users SET id = id + 1 WHERE FALSE",
                &[]
            )
            .await,
            0
        );
        drop(connection);
        let mut connection = client.connect().await.unwrap();
        assert_eq!(
            rows(&mut connection, "SELECT * FROM users", &[]).await,
            vec![vec![Value::Int(2), Value::String("Hopper".into())]]
        );
    });
}

#[test]
fn test_explicit_commit_rollback_and_guard_drop() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        {
            let mut tx = connection.begin_transaction().await.unwrap();
            tx.execute("CREATE TABLE t (id INT)", &[]).await.unwrap();
            affected(&mut tx, "INSERT INTO t VALUES (1)", &[]).await;
            assert_eq!(
                rows(&mut tx, "SELECT * FROM t", &[]).await,
                vec![vec![Value::Int(1)]]
            );
            tx.commit().await.unwrap();
        }
        {
            let mut tx = connection.begin_transaction().await.unwrap();
            affected(&mut tx, "UPDATE t SET id = 2", &[]).await;
            tx.execute("ALTER TABLE t RENAME TO changed", &[])
                .await
                .unwrap();
            tx.rollback().await.unwrap();
        }
        {
            let mut tx = connection.begin_transaction().await.unwrap();
            affected(&mut tx, "INSERT INTO t VALUES (3)", &[]).await;
            // Drop rolls back through the public transaction guard.
        }
        assert_eq!(
            rows(&mut connection, "SELECT * FROM t", &[]).await,
            vec![vec![Value::Int(1)]]
        );
        let mut second = client.connect().await.unwrap();
        assert_eq!(
            rows(&mut second, "SELECT * FROM t", &[]).await,
            vec![vec![Value::Int(1)]]
        );
        let mut tx = connection.begin_transaction().await.unwrap();
        tx.execute("CREATE TABLE temporary_work (id INT)", &[])
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        assert!(
            connection
                .execute("SELECT * FROM temporary_work", &[])
                .await
                .is_err()
        );
    });
}

#[test]
fn test_statement_failure_aborts_explicit_transaction_and_commit_cleans_up() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (id INT NOT NULL)", &[])
            .await
            .unwrap();
        let mut tx = connection.begin_transaction().await.unwrap();
        affected(&mut tx, "INSERT INTO t VALUES (1)", &[]).await;
        assert!(matches!(
            tx.execute("INSERT INTO t VALUES (NULL)", &[]).await,
            Err(ExecutionError::ConstraintViolation(_))
        ));
        assert!(matches!(
            tx.execute("SELECT * FROM t", &[]).await,
            Err(ExecutionError::InvalidQuery(_))
        ));
        assert!(matches!(
            tx.commit().await,
            Err(TransactionError::InvalidState(_))
        ));
        // Rejected commit rolled back the earlier successful INSERT as well.
        assert!(
            rows(&mut connection, "SELECT * FROM t", &[])
                .await
                .is_empty()
        );
        affected(&mut connection, "INSERT INTO t VALUES (2)", &[]).await;
        let mut tx = connection.begin_transaction().await.unwrap();
        assert!(tx.execute("SELECT (", &[]).await.is_err());
        assert!(tx.execute("DELETE FROM t", &[]).await.is_err());
        tx.rollback().await.unwrap();
        assert_eq!(
            rows(&mut connection, "SELECT * FROM t", &[]).await,
            vec![vec![Value::Int(2)]]
        );
    });
}

#[test]
fn test_autocommit_failures_are_atomic_and_session_is_reusable() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (id INT NOT NULL)", &[])
            .await
            .unwrap();
        for sql in [
            "INSERT INTO t VALUES (1), (NULL)",
            "INSERT INTO t VALUES (1), (1 / 0)",
        ] {
            assert!(connection.execute(sql, &[]).await.is_err());
            assert!(
                rows(&mut connection, "SELECT * FROM t", &[])
                    .await
                    .is_empty()
            );
        }
        affected(&mut connection, "INSERT INTO t VALUES (1), (2)", &[]).await;
        assert!(
            connection
                .execute("UPDATE t SET id = 10 / (id - 2)", &[])
                .await
                .is_err()
        );
        assert_eq!(
            rows(&mut connection, "SELECT id FROM t ORDER BY id", &[]).await,
            vec![vec![Value::Int(1)], vec![Value::Int(2)]]
        );
        for sql in [
            "SELECT missing FROM t",
            "SELECT 1; DELETE FROM t",
            "SELECT DISTINCT id FROM t",
        ] {
            assert!(connection.execute(sql, &[]).await.is_err());
        }
        assert_eq!(
            rows(&mut connection, "SELECT id FROM t ORDER BY id", &[])
                .await
                .len(),
            2
        );
    });
}

#[test]
fn test_update_uses_original_row_for_all_assignments() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (a INT, b INT)", &[])
            .await
            .unwrap();
        affected(&mut connection, "INSERT INTO t VALUES (1, 2)", &[]).await;
        affected(&mut connection, "UPDATE t SET a = b, b = a", &[]).await;
        assert_eq!(
            rows(&mut connection, "SELECT * FROM t", &[]).await,
            vec![vec![Value::Int(2), Value::Int(1)]]
        );
    });
}

#[test]
fn test_sql_null_logic_and_short_circuiting() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        assert_eq!(rows(&mut connection, "SELECT NULL = NULL, NULL + 1, NOT NULL, FALSE AND NULL, TRUE AND NULL, TRUE OR NULL, FALSE OR NULL, NULL IS NULL, NULL IS NOT NULL", &[]).await,
            vec![vec![Value::Null, Value::Null, Value::Null, Value::Boolean(false), Value::Null, Value::Boolean(true), Value::Null, Value::Boolean(true), Value::Boolean(false)]]);
        assert_eq!(
            rows(
                &mut connection,
                "SELECT FALSE AND (1 / 0 = 1), TRUE OR (1 / 0 = 1)",
                &[]
            )
            .await,
            vec![vec![Value::Boolean(false), Value::Boolean(true)]]
        );
        assert!(
            rows(&mut connection, "SELECT 1 WHERE NULL", &[])
                .await
                .is_empty()
        );
        connection
            .execute("CREATE TABLE t (id INT, label VARCHAR(8))", &[])
            .await
            .unwrap();
        affected(&mut connection, "INSERT INTO t (id) VALUES (1)", &[]).await;
        assert_eq!(
            rows(&mut connection, "SELECT * FROM t WHERE label IS NULL", &[]).await,
            vec![vec![Value::Int(1), Value::Null]]
        );
        assert!(
            rows(&mut connection, "SELECT * FROM t WHERE label = NULL", &[])
                .await
                .is_empty()
        );
        assert_eq!(
            affected(&mut connection, "DELETE FROM t WHERE label = NULL", &[]).await,
            0
        );
    });
}

#[test]
fn test_ordering_aliases_nulls_and_pagination() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (a INT, b INT)", &[])
            .await
            .unwrap();
        affected(
            &mut connection,
            "INSERT INTO t VALUES (1, 9), (2, 8), (NULL, 7), (2, 6)",
            &[],
        )
        .await;
        assert_eq!(
            rows(&mut connection, "SELECT a FROM t ORDER BY a", &[]).await,
            vec![
                vec![Value::Int(1)],
                vec![Value::Int(2)],
                vec![Value::Int(2)],
                vec![Value::Null]
            ]
        );
        assert_eq!(rows(&mut connection, "SELECT *, a + 1 AS key FROM t ORDER BY key DESC NULLS LAST, b ASC LIMIT $1 OFFSET $2", &[Value::Int(2), Value::Int(1)]).await,
            vec![vec![Value::Int(2), Value::Int(8), Value::Int(3)], vec![Value::Int(1), Value::Int(9), Value::Int(2)]]);
        assert_eq!(
            rows(
                &mut connection,
                "SELECT a FROM t ORDER BY a DESC LIMIT 1",
                &[]
            )
            .await,
            vec![vec![Value::Null]]
        );
        assert!(
            rows(&mut connection, "SELECT a FROM t LIMIT 0", &[])
                .await
                .is_empty()
        );
        assert!(
            rows(&mut connection, "SELECT a FROM t OFFSET 99", &[])
                .await
                .is_empty()
        );
    });
}

#[test]
fn test_types_checked_on_empty_tables_and_unmatched_updates() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (id INT, label VARCHAR(3))", &[])
            .await
            .unwrap();
        for sql in [
            "SELECT id + TRUE FROM t",
            "SELECT id FROM t WHERE id",
            "UPDATE t SET id = 'bad' WHERE FALSE",
            "DELETE FROM t WHERE 'bad'",
            "SELECT id = label FROM t",
        ] {
            assert!(
                matches!(
                    connection.execute(sql, &[]).await,
                    Err(ExecutionError::InvalidQuery(_))
                ),
                "{sql}"
            );
        }
        for (sql, parameters) in [
            (
                "INSERT INTO t VALUES (?, 'ok')",
                vec![Value::String("wrong".into())],
            ),
            ("INSERT INTO t VALUES (1, 'long')", vec![]),
            ("SELECT id FROM t LIMIT ?", vec![Value::Int(-1)]),
            ("SELECT id FROM t WHERE id = ?", vec![]),
        ] {
            assert!(connection.execute(sql, &parameters).await.is_err(), "{sql}");
        }
        assert!(
            rows(&mut connection, "SELECT * FROM t", &[])
                .await
                .is_empty()
        );
    });
}

#[test]
fn test_arithmetic_boundaries_and_mixed_numeric_comparison() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        assert_eq!(rows(&mut connection, "SELECT 1 + 2 * 3, 7 / 2, 7 % 2, 1 + 0.5, -9223372036854775808, 9007199254740993 > 9007199254740992.0, 9223372036854775807 < 9223372036854775808.0", &[]).await,
            vec![vec![Value::Int(7), Value::Int(3), Value::Int(1), Value::Float(1.5), Value::Int(i64::MIN), Value::Boolean(true), Value::Boolean(true)]]);
        for sql in [
            "SELECT 9223372036854775807 + 1",
            "SELECT -(-9223372036854775808)",
            "SELECT -9223372036854775808 / -1",
            "SELECT 1 / 0",
            "SELECT 1.0 / 0.0",
            "SELECT 1e308 * 1e308",
        ] {
            assert!(
                matches!(
                    connection.execute(sql, &[]).await,
                    Err(ExecutionError::InvalidQuery(_))
                ),
                "{sql}"
            );
        }
        assert_eq!(
            rows(&mut connection, "SELECT 1", &[]).await,
            vec![vec![Value::Int(1)]]
        );
    });
}

#[test]
fn test_ddl_renames_drops_and_quoted_identifiers() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE \"Users\" (\"ID\" INT)", &[])
            .await
            .unwrap();
        connection
            .execute(
                "CREATE TABLE IF NOT EXISTS \"Users\" (ignored BOOLEAN)",
                &[],
            )
            .await
            .unwrap();
        affected(&mut connection, "INSERT INTO \"Users\" VALUES (5)", &[]).await;
        connection
            .execute("ALTER TABLE \"Users\" RENAME COLUMN \"ID\" TO id", &[])
            .await
            .unwrap();
        connection
            .execute("ALTER TABLE \"Users\" RENAME TO users", &[])
            .await
            .unwrap();
        assert_eq!(
            rows(&mut connection, "SELECT id FROM users", &[]).await,
            vec![vec![Value::Int(5)]]
        );
        assert!(connection.execute("DROP VIEW users", &[]).await.is_err());
        connection
            .execute("DROP TABLE users RESTRICT", &[])
            .await
            .unwrap();
        connection
            .execute("DROP TABLE IF EXISTS users", &[])
            .await
            .unwrap();
        assert!(
            connection
                .execute("SELECT * FROM users", &[])
                .await
                .is_err()
        );
        assert!(matches!(
            connection.execute("DROP INDEX missing", &[]).await,
            Err(ExecutionError::UnsupportedFeature(_))
        ));
    });
}

#[test]
fn test_bound_values_stay_separate_and_all_storage_types_round_trip() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        connection.execute("CREATE TABLE t (n INT, f FLOAT, b BOOLEAN, d DATE, at TIME, text VARCHAR(80), code CHAR(2))", &[]).await.unwrap();
        let values = vec![
            Value::Int(4),
            Value::Float(1.5),
            Value::Boolean(true),
            Value::Date("2026-12-25".parse().unwrap()),
            Value::Time("12:30:00".parse().unwrap()),
            Value::String("'; DROP TABLE t; --".into()),
            Value::String("é日".into()),
        ];
        affected(
            &mut connection,
            "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?)",
            &values,
        )
        .await;
        assert_eq!(
            rows(
                &mut connection,
                "SELECT * FROM t WHERE d = ? AND at = ?",
                &[values[3].clone(), values[4].clone()]
            )
            .await,
            vec![values]
        );
        assert_eq!(
            rows(
                &mut connection,
                "SELECT $2, $1, $2",
                &[Value::Int(1), Value::Int(2)]
            )
            .await,
            vec![vec![Value::Int(2), Value::Int(1), Value::Int(2)]]
        );
        assert_eq!(
            rows(
                &mut connection,
                "SELECT ? OFFSET ? LIMIT ?",
                &[Value::Int(8), Value::Int(0), Value::Int(1)]
            )
            .await,
            vec![vec![Value::Int(8)]]
        );
    });
}

#[test]
fn test_materialized_results_do_not_hold_transaction_or_block_delivery() {
    block_on(async {
        let client = client();
        let mut connection = client.connect().await.unwrap();
        connection
            .execute("CREATE TABLE t (id INT)", &[])
            .await
            .unwrap();
        let values = (0..512)
            .map(|n| format!("({n})"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            affected(
                &mut connection,
                &format!("INSERT INTO t VALUES {values}"),
                &[]
            )
            .await,
            512
        );
        let ResultSet::Rows(receiver) = connection
            .execute("SELECT id FROM t ORDER BY id", &[])
            .await
            .unwrap()
        else {
            panic!("expected rows")
        };
        // A new statement succeeds before the previous receiver is polled.
        assert_eq!(affected(&mut connection, "DELETE FROM t", &[]).await, 512);
        let snapshot: Vec<_> = receiver.collect().await;
        assert_eq!(snapshot.len(), 512);
        assert_eq!(
            snapshot.first().unwrap().as_ref().unwrap(),
            &vec![Value::Int(0)]
        );
        assert_eq!(
            snapshot.last().unwrap().as_ref().unwrap(),
            &vec![Value::Int(511)]
        );
        let mut tx = connection.begin_transaction().await.unwrap();
        let result = tx.execute("SELECT 1", &[]).await.unwrap();
        tx.commit().await.unwrap();
        drop(result);
        assert!(
            rows(&mut connection, "SELECT * FROM t", &[])
                .await
                .is_empty()
        );
    });
}

#[test]
fn test_storage_constraint_errors_reach_sql_and_roll_back_batch() {
    use local_engine::query::{Statement, prepare_query};
    use local_engine::storage::{
        StorageManager, Transaction,
        catalog::{CatalogRead, RelationId},
        schema::{
            SchemaWrite,
            constraints::{ConstraintKind, CreateConstraint},
        },
    };
    block_on(async {
        let storage = SerialStorageManager::new();
        let mut tx = storage.begin_transaction().await.unwrap();
        let Statement::CreateTable { definition, .. } =
            prepare_query("CREATE TABLE t (id INT NOT NULL)")
                .unwrap()
                .statement
        else {
            panic!("expected CREATE TABLE")
        };
        tx.create_table(definition).await.unwrap();
        let Some(RelationId::Table(id)) = tx.resolve_relation("t").await.unwrap() else {
            panic!("expected table")
        };
        let table = tx.get_table(id).await.unwrap().unwrap();
        tx.create_constraint(
            id,
            CreateConstraint {
                name: "pk".into(),
                kind: ConstraintKind::PrimaryKey {
                    columns: vec![table.columns[0].id],
                },
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let client = Client::new(LocalEngine::new(storage));
        let mut connection = client.connect().await.unwrap();
        assert!(matches!(
            connection
                .execute("INSERT INTO t VALUES (1), (1)", &[])
                .await,
            Err(ExecutionError::ConstraintViolation(_))
        ));
        assert!(
            rows(&mut connection, "SELECT * FROM t", &[])
                .await
                .is_empty()
        );
        affected(&mut connection, "INSERT INTO t VALUES (1)", &[]).await;
        assert!(matches!(
            connection.execute("INSERT INTO t VALUES (1)", &[]).await,
            Err(ExecutionError::ConstraintViolation(_))
        ));
        assert_eq!(
            rows(&mut connection, "SELECT * FROM t", &[]).await,
            vec![vec![Value::Int(1)]]
        );
    });
}
