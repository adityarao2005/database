use std::collections::HashMap;

use engine::helpers::{DataType, Value};
use local_engine::storage::{StorageManager, schema::constraints::ConstraintKind};

use crate::serial::SerialStorageManager;

type TableId = <SerialStorageManager as StorageManager>::TableId;
type IndexId = <SerialStorageManager as StorageManager>::IndexId;
type RowId = <SerialStorageManager as StorageManager>::RowId;
type ViewId = <SerialStorageManager as StorageManager>::ViewId;
type ColumnId = <SerialStorageManager as StorageManager>::ColumnId;
type ConstraintId = <SerialStorageManager as StorageManager>::ConstraintId;

#[derive(Clone, Debug, PartialEq)]
pub enum Constraint {
    PrimaryKey { columns: Vec<ColumnId> },
    Unique { columns: Vec<ColumnId> },
}

impl Constraint {
    pub fn kind(&self) -> ConstraintKind<SerialStorageManager> {
        match self {
            Constraint::PrimaryKey { columns } => ConstraintKind::PrimaryKey {
                columns: columns.clone(),
            },
            Constraint::Unique { columns } => ConstraintKind::Unique {
                columns: columns.clone(),
            },
        }
    }

    pub fn from_kind(kind: ConstraintKind<SerialStorageManager>) -> Result<Self, String> {
        match kind {
            ConstraintKind::PrimaryKey { columns } => Ok(Constraint::PrimaryKey { columns }),
            ConstraintKind::Unique { columns } => Ok(Constraint::Unique { columns }),
            _ => Err("Unsupported constraint kind".to_string()),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SerialSchema {
    pub tables: HashMap<TableId, SerialTable>,
}

impl SerialSchema {
    pub fn new() -> Self {
        SerialSchema {
            tables: HashMap::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SerialTable {
    pub id: TableId,
    pub name: String,
    pub columns: Vec<SerialColumn>,
    pub constraints: HashMap<ConstraintId, SerialConstraint>,
    pub rows: HashMap<RowId, Vec<Value>>,
    pub current_row_id: RowId,
    pub current_column_id: ColumnId,
    pub current_constraint_id: ConstraintId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SerialColumn {
    pub id: ColumnId,
    pub name: String,
    pub data_type: DataType,
    pub not_null: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SerialConstraint {
    pub id: ConstraintId,
    pub constraint: Constraint,
}

pub mod shim {
    use std::collections::{HashMap, HashSet};

    use engine::helpers::Value;
    use futures::lock::OwnedMutexGuard;

    use crate::serial::data::{ColumnId, ConstraintId, RowId, SerialColumn, SerialSchema, TableId};

    pub enum TableData {
        Tombstone,
        Data {
            // rows
            upsert_rows: HashMap<RowId, Vec<Value>>,
            deleted_rows: Vec<RowId>,

            // columns
            deleted_columns: Vec<ColumnId>, // column ids
            upsert_columns: HashMap<ColumnId, SerialColumn>, // column id -> (name, data type, not null)

            // constraints
            deleted_constraints: Vec<ConstraintId>, // constraint ids
            upsert_constraints: HashMap<ConstraintId, super::Constraint>, // constraint id -> constraint
        },
    }

    pub struct SchemaProxy {
        pub schema: OwnedMutexGuard<SerialSchema>,
        pub shim: HashMap<TableId, TableData>,
    }

    #[derive(Clone, Debug, PartialEq)]
    pub struct RowData {
        pub tuple: Vec<Value>,
        pub row_id: RowId,
    }


    impl SchemaProxy {
        pub fn new(schema: OwnedMutexGuard<SerialSchema>) -> Self {
            SchemaProxy {
                schema,
                shim: HashMap::new(),
            }
        }

        // any select stuff would be done through the shim first then falls through the schema if not found in the shim

        /// Deletes a table from the schema.
        pub fn delete_table(&mut self, table_id: TableId) {
            if self.schema.tables.contains_key(&table_id) {
                self.shim.insert(table_id, TableData::Tombstone);
            } else if self.shim.contains_key(&table_id) {
                self.shim.insert(table_id, TableData::Tombstone);
            } else {
                // else does nothing
            }
        }

        pub fn get_table_data(
            &self,
            table_id: TableId,
        ) -> Option<Box<dyn Iterator<Item = RowData> + Send>> {
            match self.shim.get(&table_id) {
                None => {
                    let table = self.schema.tables.get(&table_id)?;
                    let rows: Vec<RowData> = table
                        .rows
                        .iter()
                        .map(|(&row_id, tuple)| RowData {
                            tuple: tuple.clone(),
                            row_id,
                        })
                        .collect();
                    Some(Box::new(rows.into_iter()))
                }
                Some(TableData::Tombstone) => None,
                Some(TableData::Data {
                    upsert_rows,
                    deleted_rows,
                    ..
                }) => {
                    let deleted: HashSet<RowId> = deleted_rows.iter().copied().collect();
                    let mut rows = Vec::new();

                    if let Some(table) = self.schema.tables.get(&table_id) {
                        rows.extend(
                            table
                                .rows
                                .iter()
                                .filter(|(row_id, _)| {
                                    !deleted.contains(row_id) && !upsert_rows.contains_key(row_id)
                                })
                                .map(|(&row_id, tuple)| RowData {
                                    tuple: tuple.clone(),
                                    row_id,
                                }),
                        );
                    }

                    rows.extend(
                        upsert_rows
                            .iter()
                            .filter(|(row_id, _)| !deleted.contains(row_id))
                            .map(|(&row_id, tuple)| RowData {
                                tuple: tuple.clone(),
                                row_id,
                            }),
                    );

                    Some(Box::new(rows.into_iter()))
                }
            }
        }

        pub fn get_table_columns(&self, table_id: TableId) -> Option<Vec<SerialColumn>> {
            match self.shim.get(&table_id) {
                None => {
                    let table = self.schema.tables.get(&table_id)?;
                    Some(table.columns.clone())
                }
                Some(TableData::Tombstone) => None,
                Some(TableData::Data {
                    deleted_columns,
                    upsert_columns,
                    ..
                }) => {
                    let deleted: HashSet<ColumnId> = deleted_columns.iter().copied().collect();
                    let mut cols = Vec::new();
                    let mut seen = HashSet::new();

                    if let Some(table) = self.schema.tables.get(&table_id) {
                        for col in &table.columns {
                            seen.insert(col.id);
                            if deleted.contains(&col.id) {
                                continue;
                            }
                            if let Some(updated) = upsert_columns.get(&col.id) {
                                cols.push(updated.clone());
                            } else {
                                cols.push(col.clone());
                            }
                        }
                    }

                    let mut added: Vec<SerialColumn> = upsert_columns
                        .iter()
                        .filter(|(id, _)| !seen.contains(id) && !deleted.contains(id))
                        .map(|(_, col)| col.clone())
                        .collect();
                    added.sort_by_key(|col| col.id);
                    cols.extend(added);

                    Some(cols)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use engine::helpers::{DataType, Value};
    use futures::{executor::block_on, lock::Mutex};

    use super::{
        SerialColumn, SerialSchema, SerialTable,
        shim::{RowData, SchemaProxy, TableData},
    };

    fn sample_table(table_id: u64) -> SerialTable {
        SerialTable {
            id: table_id,
            name: "users".to_string(),
            columns: vec![
                SerialColumn {
                    id: 1,
                    name: "id".to_string(),
                    data_type: DataType::Int,
                    not_null: true,
                },
                SerialColumn {
                    id: 2,
                    name: "name".to_string(),
                    data_type: DataType::Varchar { max_length: 64 },
                    not_null: false,
                },
                SerialColumn {
                    id: 3,
                    name: "active".to_string(),
                    data_type: DataType::Boolean,
                    not_null: true,
                },
            ],
            constraints: HashMap::new(),
            rows: HashMap::from([
                (1, vec![Value::Int(1), Value::String("alice".into()), Value::Boolean(true)]),
                (2, vec![Value::Int(2), Value::String("bob".into()), Value::Boolean(false)]),
                (3, vec![Value::Int(3), Value::String("carol".into()), Value::Boolean(true)]),
            ]),
            current_row_id: 4,
            current_column_id: 4,
            current_constraint_id: 1,
        }
    }

    fn proxy_with_schema(schema: SerialSchema) -> SchemaProxy {
        let mutex = Arc::new(Mutex::new(schema));
        let guard = block_on(mutex.lock_owned());
        SchemaProxy::new(guard)
    }

    #[test]
    fn test_get_table_data_falls_back_to_schema() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let proxy = proxy_with_schema(schema);

        let mut rows: Vec<RowData> = proxy.get_table_data(1).unwrap().collect();
        rows.sort_by_key(|r| r.row_id);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].row_id, 1);
        assert_eq!(rows[1].row_id, 2);
        assert_eq!(rows[2].row_id, 3);
        assert!(proxy.get_table_data(99).is_none());
    }

    #[test]
    fn test_get_table_data_tombstone_returns_none() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let mut proxy = proxy_with_schema(schema);
        proxy.delete_table(1);

        assert!(proxy.get_table_data(1).is_none());
        assert!(proxy.get_table_columns(1).is_none());
    }

    #[test]
    fn test_get_table_data_merges_upserts_and_deletes() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let mut proxy = proxy_with_schema(schema);

        proxy.shim.insert(
            1,
            TableData::Data {
                upsert_rows: HashMap::from([
                    (3, vec![Value::Int(3), Value::String("carol_updated".into()), Value::Boolean(false)]),
                    (4, vec![Value::Int(4), Value::String("dave".into()), Value::Boolean(true)]),
                ]),
                deleted_rows: vec![2],
                deleted_columns: Vec::new(),
                upsert_columns: HashMap::new(),
                deleted_constraints: Vec::new(),
                upsert_constraints: HashMap::new(),
            },
        );

        let mut rows: Vec<RowData> = proxy.get_table_data(1).unwrap().collect();
        rows.sort_by_key(|r| r.row_id);
        assert_eq!(
            rows,
            vec![
                RowData {
                    row_id: 1,
                    tuple: vec![Value::Int(1), Value::String("alice".into()), Value::Boolean(true)],
                },
                RowData {
                    row_id: 3,
                    tuple: vec![Value::Int(3), Value::String("carol_updated".into()), Value::Boolean(false)],
                },
                RowData {
                    row_id: 4,
                    tuple: vec![Value::Int(4), Value::String("dave".into()), Value::Boolean(true)],
                },
            ]
        );
    }

    #[test]
    fn test_get_table_data_shim_only_table() {
        let mut proxy = proxy_with_schema(SerialSchema::new());
        proxy.shim.insert(
            10,
            TableData::Data {
                upsert_rows: HashMap::from([(1, vec![Value::Int(42)])]),
                deleted_rows: Vec::new(),
                deleted_columns: Vec::new(),
                upsert_columns: HashMap::from([(
                    1,
                    SerialColumn {
                        id: 1,
                        name: "val".to_string(),
                        data_type: DataType::Int,
                        not_null: true,
                    },
                )]),
                deleted_constraints: Vec::new(),
                upsert_constraints: HashMap::new(),
            },
        );

        let rows: Vec<RowData> = proxy.get_table_data(10).unwrap().collect();
        assert_eq!(
            rows,
            vec![RowData {
                row_id: 1,
                tuple: vec![Value::Int(42)],
            }]
        );
        let cols = proxy.get_table_columns(10).unwrap();
        assert_eq!(cols.len(), 1);
        assert_eq!(cols[0].name, "val");
    }

    #[test]
    fn test_get_table_columns_falls_back_to_schema() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let proxy = proxy_with_schema(schema);

        let cols = proxy.get_table_columns(1).unwrap();
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[0].name, "id");
        assert_eq!(cols[1].name, "name");
        assert_eq!(cols[2].name, "active");
        assert!(proxy.get_table_columns(99).is_none());
    }

    #[test]
    fn test_get_table_columns_merges_upserts_and_deletes() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let mut proxy = proxy_with_schema(schema);

        proxy.shim.insert(
            1,
            TableData::Data {
                upsert_rows: HashMap::new(),
                deleted_rows: Vec::new(),
                deleted_columns: vec![2],
                upsert_columns: HashMap::from([
                    (
                        3,
                        SerialColumn {
                            id: 3,
                            name: "is_active".to_string(),
                            data_type: DataType::Boolean,
                            not_null: false,
                        },
                    ),
                    (
                        4,
                        SerialColumn {
                            id: 4,
                            name: "score".to_string(),
                            data_type: DataType::Float,
                            not_null: false,
                        },
                    ),
                ]),
                deleted_constraints: Vec::new(),
                upsert_constraints: HashMap::new(),
            },
        );

        let cols = proxy.get_table_columns(1).unwrap();
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[0].id, 1);
        assert_eq!(cols[0].name, "id");
        assert_eq!(cols[1].id, 3);
        assert_eq!(cols[1].name, "is_active");
        assert!(!cols[1].not_null);
        assert_eq!(cols[2].id, 4);
        assert_eq!(cols[2].name, "score");
    }
}
