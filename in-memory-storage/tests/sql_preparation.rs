use engine::helpers::{DataType, Value, errors::ExecutionError};
use futures::executor::block_on;
use in_memory_storage::serial::SerialStorageManager;
use local_engine::{
    query::{Statement, prepare_query, prepare_query_with_catalog},
    storage::{
        StorageManager, Transaction,
        schema::{SchemaWrite, TableAlteration},
    },
};

#[test]
fn test_preparation_observes_transactional_catalog_changes() {
    block_on(async {
        let storage = SerialStorageManager::new();
        let mut tx = storage.begin_transaction().await.unwrap();
        let create =
            prepare_query("CREATE TABLE Users (ID INT NOT NULL, name VARCHAR(40))").unwrap();
        let Statement::CreateTable { definition, .. } = create.statement else {
            panic!("expected CREATE TABLE")
        };
        assert_eq!(definition.columns[0].data_type, DataType::Int);
        let id = tx.create_table(definition).await.unwrap();

        for sql in [
            "SELECT u.id, u.name AS label FROM users u WHERE u.id = $1 ORDER BY label",
            "INSERT INTO users VALUES (?, ?)",
            "UPDATE users SET name = ? WHERE id = ?",
            "DELETE FROM users WHERE id = ?",
        ] {
            let query = prepare_query_with_catalog::<SerialStorageManager>(sql, &tx)
                .await
                .unwrap();
            assert!(query.parameter_count > 0);
        }
        let q = prepare_query_with_catalog::<SerialStorageManager>(
            "SELECT id FROM users WHERE id = ?",
            &tx,
        )
        .await
        .unwrap();
        q.validate_parameters(&[Value::Int(1)]).unwrap();
        for sql in [
            "SELECT missing FROM users",
            "SELECT id FROM missing",
            "INSERT INTO users VALUES (1)",
            "UPDATE users SET missing = 2",
        ] {
            assert!(
                matches!(
                    prepare_query_with_catalog::<SerialStorageManager>(sql, &tx).await,
                    Err(ExecutionError::InvalidQuery(_))
                ),
                "{sql}"
            );
        }

        tx.alter_table(
            id,
            TableAlteration::Rename {
                name: "people".into(),
            },
        )
        .await
        .unwrap();
        assert!(
            prepare_query_with_catalog::<SerialStorageManager>("SELECT * FROM people", &tx)
                .await
                .is_ok()
        );
        assert!(
            prepare_query_with_catalog::<SerialStorageManager>("SELECT * FROM users", &tx)
                .await
                .is_err()
        );
        tx.rollback().unwrap();

        let tx = storage.begin_transaction().await.unwrap();
        assert!(
            prepare_query_with_catalog::<SerialStorageManager>("SELECT * FROM people", &tx)
                .await
                .is_err()
        );
        assert!(
            prepare_query_with_catalog::<SerialStorageManager>("SELECT 1", &tx)
                .await
                .is_ok()
        );
        tx.rollback().unwrap();
    });
}
