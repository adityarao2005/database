use super::*;

#[test]
fn test_statement_classification_and_comments() {
    for (sql, kind) in [
        ("-- comment\n select 1;", QueryType::DQL),
        ("CREATE TABLE t (id INT)", QueryType::DDL),
        ("INSERT INTO t VALUES (1)", QueryType::DML),
        ("UPDATE t SET id = 2", QueryType::DML),
        ("DELETE FROM t", QueryType::DML),
        ("DROP TABLE IF EXISTS t RESTRICT", QueryType::DDL),
        ("DROP INDEX i", QueryType::DDL),
        ("DROP VIEW v", QueryType::DDL),
        ("ALTER TABLE t RENAME TO newer", QueryType::DDL),
        ("ALTER TABLE t RENAME COLUMN id TO key", QueryType::DDL),
    ] {
        assert_eq!(decode_query(sql), Ok(kind), "{sql}");
    }
}

#[test]
fn test_create_table_maps_storage_types() {
    let q = prepare_query("CREATE TABLE IF NOT EXISTS Users (ID BIGINT NOT NULL, name VARCHAR(80), flag BOOLEAN, score DOUBLE PRECISION, born DATE, at TIME, code CHAR(2))").unwrap();
    let Statement::CreateTable {
        definition,
        if_not_exists,
        ..
    } = q.statement
    else {
        panic!("expected CREATE TABLE")
    };
    assert!(if_not_exists);
    assert_eq!(definition.name, "users");
    assert_eq!(definition.columns[0].name, "id");
    assert!(!definition.columns[0].is_nullable);
    assert!(definition.columns[1].is_nullable);
    assert_eq!(
        definition
            .columns
            .iter()
            .map(|c| c.data_type.clone())
            .collect::<Vec<_>>(),
        vec![
            DataType::Int,
            DataType::Varchar { max_length: 80 },
            DataType::Boolean,
            DataType::Float,
            DataType::Date,
            DataType::Time,
            DataType::Char { length: 2 },
        ]
    );
}

#[test]
fn test_select_preserves_precedence_aliases_and_ordering() {
    let q = prepare_query("SELECT u.id, 1 + 2 * 3 AS score, u.* FROM Users AS u WHERE u.id >= ? AND u.name IS NOT NULL ORDER BY u.id DESC NULLS LAST LIMIT 5 OFFSET 2").unwrap();
    assert_eq!(q.parameter_count, 1);
    let Statement::Select(s) = q.statement else {
        panic!("expected SELECT")
    };
    assert_eq!(
        s.relation,
        Some(Relation {
            name: "users".into(),
            alias: Some("u".into())
        })
    );
    assert!(
        matches!(&s.projection[1], Projection::Expression { expr: Expression::Binary { op: BinaryOperator::Add, right, .. }, alias: Some(a) } if a == "score" && matches!(right.as_ref(), Expression::Binary { op: BinaryOperator::Multiply, .. }))
    );
    assert!(matches!(
        s.selection,
        Some(Expression::Binary {
            op: BinaryOperator::And,
            ..
        })
    ));
    assert!(!s.order_by[0].ascending);
    assert_eq!(s.order_by[0].nulls_first, Some(false));
    assert_eq!(s.limit, Some(Expression::Literal(Value::Int(5))));
    assert_eq!(s.offset, Some(Expression::Literal(Value::Int(2))));
}

#[test]
fn test_parameters_preserve_position_and_validate_count() {
    let q = prepare_query("SELECT $2, $1, $2").unwrap();
    assert_eq!(q.parameter_count, 2);
    assert!(
        q.validate_parameters(&[Value::String("'; DROP TABLE t; --".into()), Value::Int(4)])
            .is_ok()
    );
    assert!(matches!(
        q.validate_parameters(&[Value::Null]),
        Err(ExecutionError::InvalidParameters(_))
    ));
    let Statement::Select(s) = q.statement else {
        panic!("expected SELECT")
    };
    assert_eq!(
        s.projection[0],
        Projection::Expression {
            expr: Expression::Parameter(1),
            alias: None
        }
    );
    let q = prepare_query("INSERT INTO t VALUES (?, ?), (?, ?)").unwrap();
    assert_eq!(q.parameter_count, 4);
    let Statement::Insert { rows, .. } = q.statement else {
        panic!("expected INSERT")
    };
    assert_eq!(
        rows[1],
        vec![Expression::Parameter(2), Expression::Parameter(3)]
    );
    for sql in [
        "SELECT ?, $1",
        "SELECT $1, ?",
        "SELECT $0",
        "SELECT $2",
        "SELECT $01",
        "SELECT :name",
        "SELECT $999999999999999999999999999999999",
    ] {
        assert!(
            matches!(
                prepare_query(sql),
                Err(ExecutionError::InvalidParameters(_))
            ),
            "{sql}"
        );
    }
    let q = prepare_query("SELECT ?").unwrap();
    assert!(q.validate_parameters(&[Value::Float(f64::NAN)]).is_err());
}

#[test]
fn test_malformed_and_multiple_statements_fail() {
    for sql in [
        "",
        "-- comment only",
        ";",
        "SELECT FROM",
        "CREATE TABLE",
        "SELECT 1; DELETE FROM t",
        "SELECT (",
    ] {
        assert!(
            matches!(prepare_query(sql), Err(ExecutionError::InvalidQuery(_))),
            "{sql}"
        );
    }
    assert!(prepare_query("SELECT ';' /* ; SELECT 2 */;").is_ok());
}

#[test]
fn test_unsupported_features_are_not_discarded() {
    for sql in [
        "SELECT DISTINCT id FROM t",
        "SELECT count(*) FROM t",
        "SELECT * FROM a JOIN b ON a.id = b.id",
        "SELECT * FROM a, b",
        "SELECT id FROM t GROUP BY id",
        "SELECT 1 UNION SELECT 2",
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "SELECT * FROM (SELECT 1) x",
        "SELECT * FROM t FOR UPDATE",
        "SELECT * EXCEPT (id) FROM t",
        "SELECT * FROM s.t",
        "SELECT * FROM t AS x(a)",
        "SELECT CAST(1 AS INT)",
        "SELECT id IN (1, 2) FROM t",
        "INSERT INTO t SELECT 1",
        "INSERT INTO t DEFAULT VALUES",
        "INSERT INTO t VALUES (1) RETURNING id",
        "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
        "UPDATE t SET id = 1 RETURNING id",
        "DELETE FROM t RETURNING id",
        "DROP TABLE t CASCADE",
        "DROP TABLE t, u",
        "CREATE TABLE t (id INT DEFAULT 1)",
        "CREATE TABLE t (id DECIMAL(10, 2))",
        "CREATE TABLE t (name VARCHAR)",
        "CREATE TEMPORARY TABLE t (id INT)",
        "CREATE TABLE t AS SELECT 1",
        "ALTER TABLE t ADD COLUMN id INT",
        "BEGIN",
        "COMMIT",
        "TRUNCATE t",
    ] {
        assert!(
            matches!(
                prepare_query(sql),
                Err(ExecutionError::UnsupportedFeature(_))
            ),
            "{sql}"
        );
    }
}

#[test]
fn test_invalid_definitions_and_row_shapes() {
    for sql in [
        "CREATE TABLE t (id INT, ID INT)",
        "CREATE TABLE t (id INT NULL NOT NULL)",
        "CREATE TABLE t ()",
        "INSERT INTO t (id, ID) VALUES (1, 2)",
        "INSERT INTO t (a, b) VALUES (1)",
        "INSERT INTO t VALUES (1), (1, 2)",
        "UPDATE t SET id = 1, ID = 2",
        "SELECT *",
        "SELECT 1 LIMIT -1",
        "SELECT 1 LIMIT 1.5",
        "SELECT 1 OFFSET 'a'",
        "SELECT 9223372036854775808",
        "SELECT 1e999",
    ] {
        assert!(
            matches!(prepare_query(sql), Err(ExecutionError::InvalidQuery(_))),
            "{sql}"
        );
    }
    assert!(
        prepare_query(
            "SELECT -9223372036854775808, 9223372036854775807, 1.5, TRUE, NULL, 'it''s okay'"
        )
        .is_ok()
    );
}

#[test]
fn test_quoted_identifiers_keep_case() {
    let q = prepare_query("CREATE TABLE \"Users\" (\"ID\" INT, id INT)").unwrap();
    let Statement::CreateTable { definition, .. } = q.statement else {
        panic!("expected CREATE TABLE")
    };
    assert_eq!(definition.name, "Users");
    assert_eq!(definition.columns[0].name, "ID");
    assert_eq!(definition.columns[1].name, "id");
}

#[test]
fn test_limit_and_offset_parameter_types() {
    let q = prepare_query("SELECT ? LIMIT ? OFFSET ?").unwrap();
    assert!(
        q.validate_parameters(&[Value::String("value".into()), Value::Int(0), Value::Int(2)])
            .is_ok()
    );
    for bad in [
        Value::Int(-1),
        Value::Float(1.0),
        Value::Null,
        Value::Boolean(true),
    ] {
        for values in [
            vec![Value::Null, bad.clone(), Value::Int(0)],
            vec![Value::Null, Value::Int(1), bad.clone()],
        ] {
            assert!(matches!(
                q.validate_parameters(&values),
                Err(ExecutionError::InvalidParameters(_))
            ));
        }
    }
    for sql in ["SELECT 1 ORDER BY 1", "SELECT 1 ORDER BY (1)"] {
        assert!(
            matches!(
                prepare_query(sql),
                Err(ExecutionError::UnsupportedFeature(_))
            ),
            "{sql}"
        );
    }
}

#[test]
fn test_anonymous_parameters_follow_source_order() {
    let q = prepare_query("SELECT '?' AS label, ? -- ? in comment\n OFFSET ? LIMIT ?").unwrap();
    assert_eq!(q.parameter_count, 3);
    let Statement::Select(s) = q.statement else {
        panic!("expected SELECT")
    };
    assert_eq!(s.offset, Some(Expression::Parameter(1)));
    assert_eq!(s.limit, Some(Expression::Parameter(2)));
}

#[test]
fn test_prepare_primary_unique_and_index_definitions() {
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT CONSTRAINT uq UNIQUE)",
        "CREATE TABLE t (a INT, b INT, CONSTRAINT pk PRIMARY KEY (a,b), UNIQUE (b))",
        "CREATE TABLE t (a INT CONSTRAINT pk PRIMARY KEY, b INT UNIQUE NULLS DISTINCT)",
        "CREATE INDEX IF NOT EXISTS ix ON t (a,b)",
        "CREATE UNIQUE INDEX ix ON t (a)",
    ] {
        assert!(prepare_query(sql).is_ok(), "{sql}");
    }
    let q = prepare_query(
        "CREATE TABLE t (a INT, b INT, PRIMARY KEY (a,b), CONSTRAINT __key_1 UNIQUE (b))",
    )
    .unwrap();
    let Statement::CreateTable {
        definition,
        constraints,
        ..
    } = q.statement
    else {
        panic!()
    };
    assert!(definition.columns.iter().all(|c| !c.is_nullable));
    assert_ne!(constraints[0].name, constraints[1].name);
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT PRIMARY KEY)",
        "CREATE TABLE t (a INT NULL PRIMARY KEY)",
        "CREATE TABLE t (a INT, PRIMARY KEY (missing))",
        "CREATE TABLE t (a INT, UNIQUE (a,a))",
        "CREATE TABLE t (a INT, CONSTRAINT k UNIQUE (a), CONSTRAINT k PRIMARY KEY (a))",
        "CREATE INDEX ix ON t (a,a)",
    ] {
        assert!(
            matches!(prepare_query(sql), Err(ExecutionError::InvalidQuery(_))),
            "{sql}"
        );
    }
    for sql in [
        "CREATE TABLE t (a INT UNIQUE NULLS NOT DISTINCT)",
        "CREATE TABLE t (a INT, UNIQUE (a) DEFERRABLE)",
        "CREATE TABLE t (a INT, PRIMARY KEY (a DESC))",
        "CREATE TABLE t (a INT, CHECK (a > 0))",
        "CREATE INDEX ix ON t (a + 1)",
        "CREATE INDEX ix ON t (a DESC)",
        "CREATE INDEX ix ON t (a) WHERE a > 0",
        "CREATE INDEX ix ON t (a) INCLUDE (b)",
        "CREATE INDEX ix ON t USING HASH (a)",
    ] {
        assert!(
            matches!(
                prepare_query(sql),
                Err(ExecutionError::UnsupportedFeature(_))
            ),
            "{sql}"
        );
    }
}
