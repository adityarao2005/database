use std::sync::Arc;

use async_trait::async_trait;
use engine::helpers::Value;
use futures::{stream};
use local_engine::storage::{
    StorageError, StorageManager, rows::{IndexSearch, Row, RowRead, RowStream, RowWrite}, schema::{ColumnDefinition, ColumnSpec},
};

use crate::serial::{SerialStorageManager, SerialTransaction};

// TODO implement this

#[async_trait]
impl RowRead<SerialStorageManager> for SerialTransaction {
    async fn scan(
        &self,
        id: <SerialStorageManager as StorageManager>::TableId,
    ) -> Result<RowStream<SerialStorageManager>, StorageError> {
        let cols = self
            .proxy
            .get_table_columns(id)
            .ok_or_else(|| StorageError::NotFound(format!("table {id}")))?;

        let row = self
            .proxy
            .get_table_data(id)
            .ok_or_else(|| StorageError::NotFound(format!("table {id}")))?;

        let col_arc: Arc<[ColumnDefinition<SerialStorageManager>]> = cols
            .into_iter()
            .map(|col| ColumnDefinition::<SerialStorageManager> {
                id: col.id,
                spec: ColumnSpec {
                    name: col.name,
                    data_type: col.data_type.clone(),
                    is_nullable: !col.not_null,
                },
            })
            .collect::<Vec<_>>()
            .into();

        Ok(Box::pin(stream::iter(row.map(move |val| {
            Ok(Row::<SerialStorageManager> {
                columns: col_arc.clone(),
                values: val.tuple,
                row_id: val.row_id,
            })
        }))))
    }

    async fn lookup(
        &self,
        id: <SerialStorageManager as StorageManager>::IndexId,
        search: IndexSearch,
    ) -> Result<RowStream<SerialStorageManager>, StorageError> {
        todo!("No indexes yet")
    }
}

impl SerialTransaction {
    fn mutate_and_check<T>(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        mutate: impl FnOnce(&mut crate::serial::data::shim::SchemaProxy) -> Option<T>,
        not_found_msg: impl FnOnce() -> String,
    ) -> Result<T, StorageError> {
        let prev_shim = self.proxy.shim.get(&table_id).cloned();
        let result =
            mutate(&mut self.proxy).ok_or_else(|| StorageError::NotFound(not_found_msg()))?;

        if let Err(err) = self.proxy.check_table_constraints(table_id) {
            match prev_shim {
                Some(prev) => {
                    self.proxy.shim.insert(table_id, prev);
                }
                None => {
                    self.proxy.shim.remove(&table_id);
                }
            }
            return Err(err);
        }

        Ok(result)
    }
}

#[async_trait]
impl RowWrite<SerialStorageManager> for SerialTransaction {
    async fn delete(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        row_id: <SerialStorageManager as StorageManager>::RowId,
    ) -> Result<(), StorageError> {
        self.mutate_and_check(
            table_id,
            |proxy| proxy.delete_row(table_id, row_id),
            || format!("row {row_id} in table {table_id}"),
        )
    }

    async fn insert(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        values: &[Value],
    ) -> Result<<SerialStorageManager as StorageManager>::RowId, StorageError> {
        self.mutate_and_check(
            table_id,
            |proxy| proxy.insert_row(table_id, values.to_vec()),
            || format!("table {table_id}"),
        )
    }

    async fn update(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        row_id: <SerialStorageManager as StorageManager>::RowId,
        values: &[Value],
    ) -> Result<(), StorageError> {
        self.mutate_and_check(
            table_id,
            |proxy| proxy.update_row(table_id, row_id, values.to_vec()),
            || format!("row {row_id} in table {table_id}"),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use engine::helpers::{DataType, Value};
    use futures::{StreamExt, executor::block_on, lock::Mutex};
    use local_engine::storage::{
        StorageError,
        rows::{RowRead, RowWrite},
    };

    use crate::serial::{
        SerialTransaction,
        data::{
            Constraint, SerialColumn, SerialConstraint, SerialSchema, SerialTable,
            shim::{SchemaProxy, TableData},
        },
    };

    fn sample_schema() -> SerialSchema {
        let mut schema = SerialSchema::new();
        schema.tables.insert(
            1,
            SerialTable {
                id: 1,
                name: "items".to_string(),
                columns: vec![
                    SerialColumn {
                        id: 1,
                        name: "id".to_string(),
                        data_type: DataType::Int,
                        not_null: true,
                    },
                    SerialColumn {
                        id: 2,
                        name: "label".to_string(),
                        data_type: DataType::Varchar { max_length: 32 },
                        not_null: false,
                    },
                ],
                constraints: HashMap::new(),
                rows: HashMap::from([
                    (1, vec![Value::Int(10), Value::String("alpha".into())]),
                    (2, vec![Value::Int(20), Value::Null]),
                ]),
                current_row_id: 3,
                current_column_id: 3,
                current_constraint_id: 1,
            },
        );
        schema
    }

    fn tx_with_schema(schema: SerialSchema) -> SerialTransaction {
        let mutex = Arc::new(Mutex::new(schema));
        let guard = block_on(mutex.lock_owned());
        SerialTransaction {
            proxy: SchemaProxy::new(guard),
        }
    }

    #[test]
    fn test_scan_returns_rows_with_columns_from_schema() {
        let tx = tx_with_schema(sample_schema());

        let stream = block_on(tx.scan(1)).unwrap();
        let mut rows: Vec<_> = block_on(stream.collect::<Vec<_>>())
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        rows.sort_by_key(|r| r.row_id);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].columns.len(), 2);
        assert_eq!(rows[0].columns[0].spec.name, "id");
        assert!(!rows[0].columns[0].spec.is_nullable);
        assert_eq!(rows[0].columns[1].spec.name, "label");
        assert!(rows[0].columns[1].spec.is_nullable);
        assert_eq!(rows[0].row_id, 1);
        assert_eq!(rows[0].values, vec![Value::Int(10), Value::String("alpha".into())]);
        assert_eq!(rows[1].row_id, 2);
        assert_eq!(rows[1].values, vec![Value::Int(20), Value::Null]);
    }

    #[test]
    fn test_scan_merges_shim_rows_and_columns() {
        let mut tx = tx_with_schema(sample_schema());
        tx.proxy.shim.insert(
            1,
            TableData::Data {
                upsert_rows: HashMap::from([
                    (2, vec![Value::Int(20)]),
                    (3, vec![Value::Int(30)]),
                ]),
                deleted_rows: vec![1],
                deleted_columns: vec![2],
                upsert_columns: HashMap::new(),
                deleted_constraints: Vec::new(),
                upsert_constraints: HashMap::new(),
            },
        );

        let stream = block_on(tx.scan(1)).unwrap();
        let mut rows: Vec<_> = block_on(stream.collect::<Vec<_>>())
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        rows.sort_by_key(|r| r.row_id);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].columns.len(), 1);
        assert_eq!(rows[0].columns[0].spec.name, "id");
        assert_eq!(rows[0].row_id, 2);
        assert_eq!(rows[0].values, vec![Value::Int(20)]);
        assert_eq!(rows[1].row_id, 3);
        assert_eq!(rows[1].values, vec![Value::Int(30)]);
    }

    #[test]
    fn test_scan_missing_or_tombstoned_table_returns_not_found() {
        let mut tx = tx_with_schema(sample_schema());
        assert!(matches!(block_on(tx.scan(99)), Err(StorageError::NotFound(_))));

        tx.proxy.delete_table(1);
        assert!(matches!(block_on(tx.scan(1)), Err(StorageError::NotFound(_))));
    }

    fn constrained_schema() -> SerialSchema {
        let mut schema = sample_schema();
        schema.tables.get_mut(&1).unwrap().constraints.insert(
            1,
            SerialConstraint {
                id: 1,
                constraint: Constraint::PrimaryKey { columns: vec![1] },
            },
        );
        schema
    }

    #[test]
    fn test_row_write_insert_update_delete() {
        let mut tx = tx_with_schema(constrained_schema());

        let row_id = block_on(tx.insert(1, &[Value::Int(30), Value::String("gamma".into())])).unwrap();
        assert_eq!(row_id, 3);

        block_on(tx.update(1, 2, &[Value::Int(20), Value::String("beta".into())])).unwrap();
        block_on(tx.delete(1, 1)).unwrap();

        let stream = block_on(tx.scan(1)).unwrap();
        let mut rows: Vec<_> = block_on(stream.collect::<Vec<_>>())
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        rows.sort_by_key(|r| r.row_id);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].row_id, 2);
        assert_eq!(rows[0].values, vec![Value::Int(20), Value::String("beta".into())]);
        assert_eq!(rows[1].row_id, 3);
        assert_eq!(rows[1].values, vec![Value::Int(30), Value::String("gamma".into())]);
    }

    #[test]
    fn test_row_write_reverts_on_constraint_violation() {
        let mut tx = tx_with_schema(constrained_schema());

        // Violates NOT NULL on column 1 when shim has no prior entry -> shim stays empty
        let err = block_on(tx.insert(1, &[Value::Null, Value::String("bad".into())])).unwrap_err();
        assert!(matches!(err, StorageError::ConstraintViolation(_)));
        assert!(!tx.proxy.shim.contains_key(&1));

        // Perform a valid insert so shim now has state
        let valid_id = block_on(tx.insert(1, &[Value::Int(30), Value::String("gamma".into())])).unwrap();
        assert_eq!(valid_id, 3);

        // Violates PK uniqueness on insert -> reverts to prior shim state (only row 3 added)
        let err = block_on(tx.insert(1, &[Value::Int(10), Value::String("dup".into())])).unwrap_err();
        assert!(matches!(err, StorageError::ConstraintViolation(_)));

        // Violates PK uniqueness on update -> reverts row 3 back to (30, "gamma")
        let err = block_on(tx.update(1, 3, &[Value::Int(20), Value::String("dup".into())])).unwrap_err();
        assert!(matches!(err, StorageError::ConstraintViolation(_)));

        let stream = block_on(tx.scan(1)).unwrap();
        let mut rows: Vec<_> = block_on(stream.collect::<Vec<_>>())
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        rows.sort_by_key(|r| r.row_id);

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2].row_id, 3);
        assert_eq!(rows[2].values, vec![Value::Int(30), Value::String("gamma".into())]);
    }

    #[test]
    fn test_row_write_missing_targets_return_not_found() {
        let mut tx = tx_with_schema(constrained_schema());

        assert!(matches!(
            block_on(tx.insert(99, &[Value::Int(1)])),
            Err(StorageError::NotFound(_))
        ));
        assert!(matches!(
            block_on(tx.update(1, 999, &[Value::Int(1), Value::Null])),
            Err(StorageError::NotFound(_))
        ));
        assert!(matches!(
            block_on(tx.delete(1, 999)),
            Err(StorageError::NotFound(_))
        ));
    }
}
