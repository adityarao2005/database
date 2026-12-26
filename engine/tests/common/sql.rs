//! SQL, transaction, result and index behavior shared by embedded and gRPC tests.

use super::StreamExt;
use engine::{
    Client,
    connection::Executable,
    engine::Engine,
    helpers::{ResultSet, RowSet, Value, errors::ExecutionError},
};

pub(crate) async fn cursor(
    session: &mut impl Executable,
    sql: &str,
    parameters: &[Value],
) -> RowSet {
    let ResultSet::Rows(rows) = session.execute(sql, parameters).await.unwrap() else {
        panic!("rows expected: {sql}")
    };
    rows
}
pub(crate) async fn rows(
    session: &mut impl Executable,
    sql: &str,
    parameters: &[Value],
) -> Vec<Vec<Value>> {
    cursor(session, sql, parameters)
        .await
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap()
}
pub(crate) async fn count(session: &mut impl Executable, sql: &str, parameters: &[Value]) -> u64 {
    let ResultSet::DMLSuccess {
        affected_rows: Some(count),
    } = session.execute(sql, parameters).await.unwrap()
    else {
        panic!("mutation expected")
    };
    count
}

pub(crate) async fn sql_contract<E: Engine>(client: &Client<E>) -> Vec<Vec<Value>> {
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

pub(crate) async fn key_index_contract<E: Engine>(client: &Client<E>) {
    let mut conn = client.connect().await.unwrap();
    conn.execute(
        "CREATE TABLE keys (id INT PRIMARY KEY, email INT CONSTRAINT mail UNIQUE)",
        &[],
    )
    .await
    .unwrap();
    count(
        &mut conn,
        "INSERT INTO keys VALUES (1,10),(2,NULL),(3,NULL)",
        &[],
    )
    .await;
    for sql in [
        "INSERT INTO keys VALUES (NULL,20)",
        "INSERT INTO keys VALUES (4,40),(1,50)",
        "UPDATE keys SET email = 10 WHERE id = 2",
        "UPDATE keys SET id = 1 WHERE id = 3",
    ] {
        assert!(
            matches!(
                conn.execute(sql, &[]).await,
                Err(ExecutionError::ConstraintViolation(_))
            ),
            "{sql}"
        );
    }
    assert_eq!(
        rows(&mut conn, "SELECT id FROM keys ORDER BY id", &[]).await,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)]
        ]
    );
    {
        let mut tx = conn.begin_transaction().await.unwrap();
        tx.execute(
            "CREATE TABLE abandoned (a INT, b INT, PRIMARY KEY(a,b), UNIQUE(b))",
            &[],
        )
        .await
        .unwrap();
        tx.execute("INSERT INTO abandoned VALUES (1,2)", &[])
            .await
            .unwrap();
        assert!(
            tx.execute("INSERT INTO abandoned VALUES (1,2)", &[])
                .await
                .is_err()
        );
        assert!(tx.commit().await.is_err());
    }
    assert!(conn.execute("SELECT * FROM abandoned", &[]).await.is_err());
    conn.execute(
        "CREATE TABLE composite (a INT, b INT, c INT, PRIMARY KEY(a,b), UNIQUE(b,c))",
        &[],
    )
    .await
    .unwrap();
    count(
        &mut conn,
        "INSERT INTO composite VALUES (1,1,NULL),(1,2,3),(2,1,NULL)",
        &[],
    )
    .await;
    assert!(
        conn.execute("INSERT INTO composite VALUES (1,1,9)", &[])
            .await
            .is_err()
    );
    assert!(
        conn.execute("INSERT INTO composite VALUES (2,2,3)", &[])
            .await
            .is_err()
    );
    conn.execute("CREATE INDEX pair ON composite(a,b)", &[])
        .await
        .unwrap();
    conn.execute("CREATE INDEX IF NOT EXISTS pair ON composite(c)", &[])
        .await
        .unwrap();
    assert!(
        conn.execute("CREATE INDEX pair ON keys(id)", &[])
            .await
            .is_err()
    );
    for (sql, expected) in [
        ("SELECT b FROM composite WHERE a=1 ORDER BY b", vec![1, 2]),
        ("SELECT b FROM composite WHERE a=1 AND b>=2", vec![2]),
        (
            "SELECT b FROM composite WHERE 1=a AND 2>=b ORDER BY b",
            vec![1, 2],
        ),
        ("SELECT b FROM composite WHERE a=1 AND b>2 AND b<1", vec![]),
        ("SELECT b FROM composite WHERE a=1 AND b=2 AND c=4", vec![]),
        (
            "SELECT b FROM composite WHERE a=1 OR b=1 ORDER BY a,b",
            vec![1, 2, 1],
        ),
        ("SELECT b FROM composite WHERE a=1.0 AND b=2.0", vec![2]),
    ] {
        assert_eq!(
            rows(&mut conn, sql, &[]).await,
            expected
                .into_iter()
                .map(|n| vec![Value::Int(n)])
                .collect::<Vec<_>>(),
            "{sql}"
        );
    }
    assert_eq!(
        rows(
            &mut conn,
            "SELECT c FROM composite WHERE a=$1 AND b=$2",
            &[Value::Int(1), Value::Int(2)]
        )
        .await,
        vec![vec![Value::Int(3)]]
    );
    conn.execute("CREATE UNIQUE INDEX unique_email ON keys(email)", &[])
        .await
        .unwrap();
    assert!(
        conn.execute("CREATE UNIQUE INDEX bad ON composite(a)", &[])
            .await
            .is_err()
    );
    conn.execute("DROP INDEX IF EXISTS bad", &[]).await.unwrap();
    {
        let mut tx = conn.begin_transaction().await.unwrap();
        tx.execute("DROP INDEX pair", &[]).await.unwrap();
        tx.execute("CREATE INDEX transient ON composite(c)", &[])
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
    assert!(conn.execute("DROP INDEX transient", &[]).await.is_err());
    {
        let mut tx = conn.begin_transaction().await.unwrap();
        tx.execute("UPDATE composite SET b=4 WHERE a=1 AND b=2", &[])
            .await
            .unwrap();
        assert_eq!(
            rows(&mut tx, "SELECT b FROM composite WHERE a=1 AND b=4", &[]).await,
            vec![vec![Value::Int(4)]]
        );
        tx.rollback().await.unwrap();
    }
    assert!(
        rows(&mut conn, "SELECT b FROM composite WHERE a=1 AND b=4", &[])
            .await
            .is_empty()
    );
    conn.execute("ALTER TABLE composite RENAME COLUMN b TO renamed", &[])
        .await
        .unwrap();
    conn.execute("ALTER TABLE composite RENAME TO renamed_table", &[])
        .await
        .unwrap();
    assert_eq!(
        rows(
            &mut conn,
            "SELECT renamed FROM renamed_table WHERE a=1 AND renamed=2",
            &[]
        )
        .await,
        vec![vec![Value::Int(2)]]
    );
    count(&mut conn, "DELETE FROM renamed_table WHERE renamed=2", &[]).await;
    assert!(
        rows(
            &mut conn,
            "SELECT * FROM renamed_table WHERE a=1 AND renamed=2",
            &[]
        )
        .await
        .is_empty()
    );
    conn.execute("DROP TABLE renamed_table", &[]).await.unwrap();
    assert!(conn.execute("DROP INDEX pair", &[]).await.is_err());
    conn.execute("DROP INDEX unique_email", &[]).await.unwrap();
    // The independently declared SQL UNIQUE constraint still enforces the key.
    assert!(
        conn.execute("INSERT INTO keys VALUES (4,10)", &[])
            .await
            .is_err()
    );
    conn.execute(
        "CREATE TABLE persistent (id INT PRIMARY KEY, label INT UNIQUE)",
        &[],
    )
    .await
    .unwrap();
    count(
        &mut conn,
        "INSERT INTO persistent VALUES (1,10),(2,NULL)",
        &[],
    )
    .await;
    conn.execute(
        "CREATE UNIQUE INDEX persistent_ix ON persistent(label)",
        &[],
    )
    .await
    .unwrap();
}
