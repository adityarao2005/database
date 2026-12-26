use std::sync::Arc;

use async_trait::async_trait;
use engine::helpers::Value;
use futures::stream;
use local_engine::storage::{
    StorageError, StorageManager,
    rows::{IndexSearch, Row, RowRead, RowStream, RowWrite},
    schema::{ColumnDefinition, ColumnSpec},
};

use crate::serial::{
    SerialStorageManager, SerialTransaction,
    data::{RowId, TableDelta},
};

#[async_trait]
impl RowRead<SerialStorageManager> for SerialTransaction {
    async fn scan(
        &self,
        id: <SerialStorageManager as StorageManager>::TableId,
    ) -> Result<RowStream<SerialStorageManager>, StorageError> {
        let cols = self
            .head
            .get_table_columns(id)
            .ok_or_else(|| StorageError::NotFound(format!("table {id}")))?;

        let last = self
            .head
            .last_row_id(id)
            .ok_or_else(|| StorageError::NotFound(format!("table {id}")))?;
        let snapshot = self.head.clone();
        // IDs are monotonically allocated. Deleted IDs are skipped without
        // materializing a tuple vector or an ID list for the full table.
        let rows = (1..=last).filter_map(move |row_id| snapshot.get_row(id, row_id));

        let col_arc: Arc<[ColumnDefinition<SerialStorageManager>]> = cols
            .into_iter()
            .map(|col| ColumnDefinition::<SerialStorageManager> {
                id: col.id,
                spec: ColumnSpec {
                    name: col.name,
                    data_type: col.data_type,
                    is_nullable: !col.not_null,
                },
            })
            .collect::<Vec<_>>()
            .into();

        Ok(Box::pin(stream::iter(rows.map(move |val| {
            Ok(Row::<SerialStorageManager> {
                columns: col_arc.clone(),
                values: val.tuple,
                row_id: val.row_id,
            })
        }))))
    }

    async fn lookup(
        &self,
        id: u64,
        search: IndexSearch,
    ) -> Result<RowStream<SerialStorageManager>, StorageError> {
        use local_engine::storage::catalog::CatalogRead;
        let index = self
            .indexes
            .get(&id)
            .ok_or_else(|| StorageError::NotFound(format!("index {id}")))?;
        let ids = index.lookup(search)?;
        let table_id = index.table_id;
        let columns = self
            .get_table(table_id)
            .await?
            .ok_or_else(|| StorageError::NotFound("index table".into()))?
            .columns;
        let snapshot = self.head.clone();
        Ok(Box::pin(stream::iter(ids.into_iter().map(move |row_id| {
            let row = snapshot
                .get_row(table_id, row_id)
                .ok_or_else(|| StorageError::Unusable("index refers to missing row".into()))?;
            Ok(Row {
                columns: columns.clone(),
                values: row.tuple,
                row_id,
            })
        }))))
    }
}

#[async_trait]
impl RowWrite<SerialStorageManager> for SerialTransaction {
    async fn delete(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        row_ids: &[<SerialStorageManager as StorageManager>::RowId],
    ) -> Result<(), StorageError> {
        if self.head.get_table_name(table_id).is_none() {
            return Err(StorageError::NotFound(format!("table {table_id}")));
        }

        for &row_id in row_ids {
            if !self.head.row_exists(table_id, row_id) {
                return Err(StorageError::NotFound(format!(
                    "row {row_id} in table {table_id}"
                )));
            }
        }

        self.try_commit(table_id, |commit| {
            let mut delta = TableDelta::empty_data();
            if let TableDelta::Data { deleted_rows, .. } = &mut delta {
                for &row_id in row_ids {
                    deleted_rows.insert(row_id);
                }
            }
            commit.tables.insert(table_id, delta);
            Ok(())
        })
    }

    async fn insert(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        values: &[&[Value]],
    ) -> Result<Vec<<SerialStorageManager as StorageManager>::RowId>, StorageError> {
        let mut next_id = self
            .head
            .last_row_id(table_id)
            .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?;

        let mut new_ids = Vec::with_capacity(values.len());
        self.try_commit(table_id, |commit| {
            let mut delta = TableDelta::empty_data();
            if let TableDelta::Data {
                last_row_id,
                upsert_rows,
                ..
            } = &mut delta
            {
                for row in values {
                    next_id += 1;
                    new_ids.push(next_id);
                    upsert_rows.insert(next_id, row.to_vec());
                }
                if !values.is_empty() {
                    *last_row_id = Some(next_id);
                }
            }
            commit.tables.insert(table_id, delta);
            Ok(new_ids)
        })
    }

    async fn update(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        updates: &[(<SerialStorageManager as StorageManager>::RowId, &[Value])],
    ) -> Result<(), StorageError> {
        if self.head.get_table_name(table_id).is_none() {
            return Err(StorageError::NotFound(format!("table {table_id}")));
        }

        for &(row_id, _) in updates {
            if !self.head.row_exists(table_id, row_id) {
                return Err(StorageError::NotFound(format!(
                    "row {row_id} in table {table_id}"
                )));
            }
        }

        self.try_commit(table_id, |commit| {
            let mut delta = TableDelta::empty_data();
            if let TableDelta::Data { upsert_rows, .. } = &mut delta {
                for &(row_id, tuple) in updates {
                    upsert_rows.insert(row_id, tuple.to_vec());
                }
            }
            commit.tables.insert(table_id, delta);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use engine::Client;
    use engine::helpers::{DataType, Value};
    use futures::{StreamExt, executor::block_on};
    use local_engine::storage::{
        StorageError, StorageManager, Transaction,
        catalog::{CatalogRead, RelationId},
        rows::{RowRead, RowWrite},
        schema::{
            ColumnSpec, CreateTable, SchemaWrite, TableAlteration,
            constraints::{ConstraintKind, CreateConstraint},
        },
    };

    use crate::serial::SerialStorageManager;
    use local_engine::LocalEngine;

    fn setup_manager_with_users() -> (SerialStorageManager, u64) {
        let mgr = SerialStorageManager::new();
        let mut tx = block_on(mgr.begin_transaction()).unwrap();
        let table_id = block_on(tx.create_table(CreateTable {
            name: "users".to_string(),
            columns: vec![
                ColumnSpec {
                    name: "id".to_string(),
                    data_type: DataType::Int,
                    is_nullable: false,
                },
                ColumnSpec {
                    name: "email".to_string(),
                    data_type: DataType::Varchar { max_length: 64 },
                    is_nullable: true,
                },
            ],
        }))
        .unwrap();

        block_on(tx.create_constraint(
            table_id,
            CreateConstraint {
                name: "pk_users".to_string(),
                kind: ConstraintKind::PrimaryKey { columns: vec![1] },
            },
        ))
        .unwrap();

        block_on(tx.commit()).unwrap();
        (mgr, table_id)
    }

    #[test]
    fn test_ddl_dml_and_commit_persists() {
        let (mgr, table_id) = setup_manager_with_users();

        let mut tx = block_on(mgr.begin_transaction()).unwrap();
        let ids = block_on(tx.insert(
            table_id,
            &[
                &[Value::Int(1), Value::String("a@x.com".into())],
                &[Value::Int(2), Value::String("b@x.com".into())],
            ],
        ))
        .unwrap();
        assert_eq!(ids, vec![1, 2]);

        block_on(tx.update(
            table_id,
            &[(2, &[Value::Int(2), Value::String("b2@x.com".into())])],
        ))
        .unwrap();
        block_on(tx.delete(table_id, &[1])).unwrap();
        block_on(tx.commit()).unwrap();

        let tx2 = block_on(mgr.begin_transaction()).unwrap();
        assert!(matches!(
            block_on(tx2.resolve_relation("users")).unwrap(),
            Some(RelationId::Table(id)) if id == table_id
        ));
        let stream = block_on(tx2.scan(table_id)).unwrap();
        let rows: Vec<_> = block_on(stream.collect::<Vec<_>>())
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].row_id, 2);
        assert_eq!(
            rows[0].values,
            vec![Value::Int(2), Value::String("b2@x.com".into())]
        );
    }

    #[test]
    fn test_failed_commit_drops_delta_and_preserves_prior_state() {
        let (mgr, table_id) = setup_manager_with_users();

        let mut tx = block_on(mgr.begin_transaction()).unwrap();
        block_on(tx.insert(table_id, &[&[Value::Int(1), Value::Null]])).unwrap();

        // Batch insert where second row duplicates PK -> whole batch commit is dropped
        let err = block_on(tx.insert(
            table_id,
            &[&[Value::Int(2), Value::Null], &[Value::Int(1), Value::Null]],
        ))
        .unwrap_err();
        assert!(matches!(err, StorageError::ConstraintViolation(_)));

        // Only row 1 from the first insert should be visible
        let stream = block_on(tx.scan(table_id)).unwrap();
        let rows: Vec<_> = block_on(stream.collect::<Vec<_>>())
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values, vec![Value::Int(1), Value::Null]);
    }

    #[test]
    fn test_rollback_discards_changes_and_ddl_works() {
        let (mgr, table_id) = setup_manager_with_users();

        let mut tx = block_on(mgr.begin_transaction()).unwrap();
        block_on(tx.alter_table(
            table_id,
            TableAlteration::Rename {
                name: "accounts".to_string(),
            },
        ))
        .unwrap();
        block_on(tx.alter_table(
            table_id,
            TableAlteration::RenameColumn {
                column_id: 2,
                name: "mail".to_string(),
            },
        ))
        .unwrap();
        assert!(matches!(
            block_on(tx.resolve_relation("accounts")).unwrap(),
            Some(RelationId::Table(id)) if id == table_id
        ));
        let col = block_on(tx.get_column(table_id, 2)).unwrap().unwrap();
        assert_eq!(col.spec.name, "mail");

        tx.rollback().unwrap();

        let mut tx2 = block_on(mgr.begin_transaction()).unwrap();
        assert!(matches!(
            block_on(tx2.resolve_relation("users")).unwrap(),
            Some(RelationId::Table(id)) if id == table_id
        ));
        assert!(
            block_on(tx2.resolve_relation("accounts"))
                .unwrap()
                .is_none()
        );

        block_on(tx2.drop_constraint(table_id, 1)).unwrap();
        block_on(tx2.drop_table(table_id)).unwrap();
        assert!(block_on(tx2.resolve_relation("users")).unwrap().is_none());
        assert!(matches!(
            block_on(tx2.scan(table_id)),
            Err(StorageError::NotFound(_))
        ));
    }

    #[test]
    fn test_dropping_unfinished_storage_transaction_discards_changes() {
        let (mgr, table_id) = setup_manager_with_users();

        let mut tx = block_on(mgr.begin_transaction()).unwrap();
        block_on(tx.insert(table_id, &[&[Value::Int(1), Value::Null]])).unwrap();
        drop(tx);

        // Acquiring another transaction also proves that dropping the first one
        // released the serial provider's lock.
        let tx = block_on(mgr.begin_transaction()).unwrap();
        let stream = block_on(tx.scan(table_id)).unwrap();
        let rows: Vec<_> = block_on(stream.collect::<Vec<_>>())
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(rows.is_empty());
    }

    #[test]
    fn test_local_client_can_drop_connection_after_transaction_guard() {
        let client = Client::new(LocalEngine::new(SerialStorageManager::new()));
        let mut connection = block_on(client.connect()).unwrap();

        // Safe Rust prevents dropping the borrowed connection first. Dropping
        // the unfinished guard requests rollback before connection destruction.
        let transaction = block_on(connection.begin_transaction()).unwrap();
        drop(transaction);
        drop(connection);
    }
}
