use std::collections::HashMap;

use engine::helpers::{DataType, Value};
use local_engine::storage::{StorageError, StorageManager, schema::constraints::ConstraintKind};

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
    use local_engine::storage::StorageError;

    use crate::serial::data::{
        ColumnId, Constraint, ConstraintId, RowId, SerialColumn, SerialConstraint, SerialSchema,
        TableId,
    };

    #[derive(Clone, Debug, PartialEq)]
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

        fn ensure_shim_data<'a>(
            shim: &'a mut HashMap<TableId, TableData>,
            schema: &SerialSchema,
            table_id: TableId,
        ) -> Option<&'a mut TableData> {
            if !shim.contains_key(&table_id) {
                if !schema.tables.contains_key(&table_id) {
                    return None;
                }
                shim.insert(
                    table_id,
                    TableData::Data {
                        upsert_rows: HashMap::new(),
                        deleted_rows: Vec::new(),
                        deleted_columns: Vec::new(),
                        upsert_columns: HashMap::new(),
                        deleted_constraints: Vec::new(),
                        upsert_constraints: HashMap::new(),
                    },
                );
            }

            match shim.get_mut(&table_id) {
                Some(TableData::Tombstone) | None => None,
                Some(data @ TableData::Data { .. }) => Some(data),
            }
        }

        fn row_exists(
            schema: &SerialSchema,
            table_id: TableId,
            row_id: RowId,
            upsert_rows: &HashMap<RowId, Vec<Value>>,
            deleted_rows: &[RowId],
        ) -> bool {
            if deleted_rows.contains(&row_id) {
                return false;
            }
            upsert_rows.contains_key(&row_id)
                || schema
                    .tables
                    .get(&table_id)
                    .is_some_and(|table| table.rows.contains_key(&row_id))
        }

        // any select stuff would be done through the shim first then falls through the schema if not found in the shim

        /// Inserts a new row into the shim, generating the next `RowId`.
        pub fn insert_row(&mut self, table_id: TableId, values: Vec<Value>) -> Option<RowId> {
            let TableData::Data {
                upsert_rows,
                deleted_rows,
                ..
            } = Self::ensure_shim_data(&mut self.shim, &self.schema, table_id)?
            else {
                return None;
            };

            let last_schema_id = self
                .schema
                .tables
                .get(&table_id)
                .and_then(|table| table.rows.keys().copied().max())
                .unwrap_or(0);
            let last_upsert_id = upsert_rows.keys().copied().max().unwrap_or(0);
            let last_deleted_id = deleted_rows.iter().copied().max().unwrap_or(0);
            let next_row_id = last_schema_id.max(last_upsert_id).max(last_deleted_id) + 1;

            upsert_rows.insert(next_row_id, values);
            Some(next_row_id)
        }

        /// Updates an existing row in the shim's upserts.
        pub fn update_row(
            &mut self,
            table_id: TableId,
            row_id: RowId,
            values: Vec<Value>,
        ) -> Option<()> {
            let TableData::Data {
                upsert_rows,
                deleted_rows,
                ..
            } = Self::ensure_shim_data(&mut self.shim, &self.schema, table_id)?
            else {
                return None;
            };

            if !Self::row_exists(&self.schema, table_id, row_id, upsert_rows, deleted_rows) {
                return None;
            }

            upsert_rows.insert(row_id, values);
            Some(())
        }

        /// Marks a row as deleted by recording a row tombstone in the shim.
        pub fn delete_row(&mut self, table_id: TableId, row_id: RowId) -> Option<()> {
            let TableData::Data {
                upsert_rows,
                deleted_rows,
                ..
            } = Self::ensure_shim_data(&mut self.shim, &self.schema, table_id)?
            else {
                return None;
            };

            if !Self::row_exists(&self.schema, table_id, row_id, upsert_rows, deleted_rows) {
                return None;
            }

            upsert_rows.remove(&row_id);
            deleted_rows.push(row_id);
            Some(())
        }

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

        pub fn get_table_constraints(&self, table_id: TableId) -> Option<Vec<SerialConstraint>> {
            match self.shim.get(&table_id) {
                None => {
                    let table = self.schema.tables.get(&table_id)?;
                    Some(table.constraints.values().cloned().collect())
                }
                Some(TableData::Tombstone) => None,
                Some(TableData::Data {
                    deleted_constraints,
                    upsert_constraints,
                    ..
                }) => {
                    let deleted: HashSet<ConstraintId> =
                        deleted_constraints.iter().copied().collect();
                    let mut constraints = Vec::new();
                    let mut seen = HashSet::new();

                    if let Some(table) = self.schema.tables.get(&table_id) {
                        for (id, existing) in &table.constraints {
                            seen.insert(*id);
                            if deleted.contains(id) {
                                continue;
                            }
                            if let Some(updated) = upsert_constraints.get(id) {
                                constraints.push(SerialConstraint {
                                    id: *id,
                                    constraint: updated.clone(),
                                });
                            } else {
                                constraints.push(existing.clone());
                            }
                        }
                    }

                    for (id, constraint) in upsert_constraints {
                        if !seen.contains(id) && !deleted.contains(id) {
                            constraints.push(SerialConstraint {
                                id: *id,
                                constraint: constraint.clone(),
                            });
                        }
                    }

                    Some(constraints)
                }
            }
        }

        /// Walks all effective rows (schema + shim) for `table_id` and verifies
        /// `NOT NULL` columns, `PRIMARY KEY`, and `UNIQUE` constraints.
        pub fn check_table_constraints(&self, table_id: TableId) -> Result<(), StorageError> {
            if matches!(self.shim.get(&table_id), Some(TableData::Tombstone)) {
                return Ok(());
            }

            let cols = self
                .get_table_columns(table_id)
                .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?;
            let rows: Vec<RowData> = self
                .get_table_data(table_id)
                .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?
                .collect();
            let constraints = self
                .get_table_constraints(table_id)
                .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?;

            let col_index: HashMap<ColumnId, usize> =
                cols.iter().enumerate().map(|(i, c)| (c.id, i)).collect();

            // Check NOT NULL columns across all rows.
            for row in &rows {
                if row.tuple.len() != cols.len() {
                    return Err(StorageError::ConstraintViolation(format!(
                        "row {} has {} values, expected {}",
                        row.row_id,
                        row.tuple.len(),
                        cols.len()
                    )));
                }
                for (idx, col) in cols.iter().enumerate() {
                    if col.not_null && matches!(row.tuple[idx], Value::Null) {
                        return Err(StorageError::ConstraintViolation(format!(
                            "column '{}' cannot be null",
                            col.name
                        )));
                    }
                }
            }

            // Check PRIMARY KEY and UNIQUE constraints across all rows.
            for SerialConstraint { constraint, .. } in &constraints {
                let (key_cols, allow_nulls) = match constraint {
                    Constraint::PrimaryKey { columns } => (columns, false),
                    Constraint::Unique { columns } => (columns, true),
                };

                let indices: Vec<usize> = key_cols
                    .iter()
                    .map(|col_id| {
                        col_index.get(col_id).copied().ok_or_else(|| {
                            StorageError::InvalidInput(format!(
                                "unknown column id {col_id} in constraint"
                            ))
                        })
                    })
                    .collect::<Result<_, _>>()?;

                let mut seen_keys: Vec<Vec<&Value>> = Vec::new();
                for row in &rows {
                    let key: Vec<&Value> = indices.iter().map(|&idx| &row.tuple[idx]).collect();
                    let has_null = key.iter().any(|v| matches!(v, Value::Null));

                    if has_null {
                        if !allow_nulls {
                            return Err(StorageError::ConstraintViolation(
                                "primary key column cannot be null".to_string(),
                            ));
                        }
                        continue;
                    }

                    if seen_keys.iter().any(|existing| existing == &key) {
                        let kind = if allow_nulls { "unique" } else { "primary key" };
                        return Err(StorageError::ConstraintViolation(format!(
                            "duplicate {kind} value"
                        )));
                    }
                    seen_keys.push(key);
                }
            }

            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use engine::helpers::{DataType, Value};
    use futures::{executor::block_on, lock::Mutex};
    use local_engine::storage::StorageError;

    use super::{
        Constraint, SerialColumn, SerialConstraint, SerialSchema, SerialTable,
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

    #[test]
    fn test_insert_row_generates_incrementing_ids() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let mut proxy = proxy_with_schema(schema);

        let id1 = proxy
            .insert_row(1, vec![Value::Int(4), Value::String("dave".into()), Value::Boolean(true)])
            .unwrap();
        let id2 = proxy
            .insert_row(1, vec![Value::Int(5), Value::String("eve".into()), Value::Boolean(false)])
            .unwrap();

        assert_eq!(id1, 4);
        assert_eq!(id2, 5);
        assert!(proxy.insert_row(99, vec![]).is_none());

        proxy.delete_table(1);
        assert!(proxy.insert_row(1, vec![]).is_none());
    }

    #[test]
    fn test_update_row_updates_schema_and_shim_rows() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let mut proxy = proxy_with_schema(schema);

        // Update an existing schema row
        assert!(
            proxy
                .update_row(1, 2, vec![Value::Int(2), Value::String("bob_v2".into()), Value::Boolean(true)])
                .is_some()
        );
        // Insert then update a shim row
        let new_id = proxy
            .insert_row(1, vec![Value::Int(4), Value::String("dave".into()), Value::Boolean(false)])
            .unwrap();
        assert!(
            proxy
                .update_row(1, new_id, vec![Value::Int(4), Value::String("dave_v2".into()), Value::Boolean(true)])
                .is_some()
        );
        // Updating missing row or missing table fails
        assert!(proxy.update_row(1, 999, vec![]).is_none());
        assert!(proxy.update_row(99, 1, vec![]).is_none());

        let mut rows: Vec<RowData> = proxy.get_table_data(1).unwrap().collect();
        rows.sort_by_key(|r| r.row_id);
        assert_eq!(
            rows.iter().find(|r| r.row_id == 2).unwrap().tuple,
            vec![Value::Int(2), Value::String("bob_v2".into()), Value::Boolean(true)]
        );
        assert_eq!(
            rows.iter().find(|r| r.row_id == new_id).unwrap().tuple,
            vec![Value::Int(4), Value::String("dave_v2".into()), Value::Boolean(true)]
        );
    }

    #[test]
    fn test_delete_row_adds_tombstone_and_blocks_reuse() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let mut proxy = proxy_with_schema(schema);

        let inserted_id = proxy
            .insert_row(1, vec![Value::Int(4), Value::String("dave".into()), Value::Boolean(true)])
            .unwrap();
        assert_eq!(inserted_id, 4);

        // Delete both a schema row and the newly inserted shim row
        assert!(proxy.delete_row(1, 2).is_some());
        assert!(proxy.delete_row(1, inserted_id).is_some());
        // Deleting again or updating a deleted row returns None
        assert!(proxy.delete_row(1, 2).is_none());
        assert!(proxy.update_row(1, 2, vec![]).is_none());
        assert!(proxy.delete_row(1, 999).is_none());

        // Next insert does not reuse deleted row id 4
        let next_id = proxy
            .insert_row(1, vec![Value::Int(5), Value::String("eve".into()), Value::Boolean(false)])
            .unwrap();
        assert_eq!(next_id, 5);

        let mut rows: Vec<RowData> = proxy.get_table_data(1).unwrap().collect();
        rows.sort_by_key(|r| r.row_id);
        let ids: Vec<u64> = rows.iter().map(|r| r.row_id).collect();
        assert_eq!(ids, vec![1, 3, 5]);
    }

    fn constrained_table() -> SerialTable {
        let mut table = sample_table(1);
        table.constraints.insert(
            1,
            SerialConstraint {
                id: 1,
                constraint: Constraint::PrimaryKey { columns: vec![1] },
            },
        );
        table.constraints.insert(
            2,
            SerialConstraint {
                id: 2,
                constraint: Constraint::Unique { columns: vec![2] },
            },
        );
        table
    }

    #[test]
    fn test_check_table_constraints_valid_and_multiple_nulls_in_unique() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, constrained_table());
        let mut proxy = proxy_with_schema(schema);

        proxy.insert_row(1, vec![Value::Int(4), Value::Null, Value::Boolean(false)]);
        proxy.insert_row(1, vec![Value::Int(5), Value::Null, Value::Boolean(true)]);

        assert!(proxy.check_table_constraints(1).is_ok());
        assert!(matches!(
            proxy.check_table_constraints(99),
            Err(StorageError::NotFound(_))
        ));

        proxy.delete_table(1);
        assert!(proxy.check_table_constraints(1).is_ok());
    }

    #[test]
    fn test_check_table_constraints_rejects_not_null_violation() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, constrained_table());
        let mut proxy = proxy_with_schema(schema);

        // Column 3 ("active") is not_null: true
        proxy.insert_row(1, vec![Value::Int(4), Value::String("dave".into()), Value::Null]);

        assert!(matches!(
            proxy.check_table_constraints(1),
            Err(StorageError::ConstraintViolation(_))
        ));
    }

    #[test]
    fn test_check_table_constraints_rejects_primary_key_null_and_duplicate() {
        let mut schema = SerialSchema::new();
        let mut table = constrained_table();
        table.columns[0].not_null = false; // isolate PK null check from column not_null
        schema.tables.insert(1, table);

        let mut proxy = proxy_with_schema(schema);
        proxy.insert_row(1, vec![Value::Null, Value::String("dave".into()), Value::Boolean(true)]);
        assert!(matches!(
            proxy.check_table_constraints(1),
            Err(StorageError::ConstraintViolation(_))
        ));

        // Replace with duplicate PK matching existing schema row (id = 1)
        proxy.update_row(
            1,
            4,
            vec![Value::Int(1), Value::String("dave".into()), Value::Boolean(true)],
        );
        assert!(matches!(
            proxy.check_table_constraints(1),
            Err(StorageError::ConstraintViolation(_))
        ));
    }

    #[test]
    fn test_check_table_constraints_unique_respects_shim_deletes() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, constrained_table());
        let mut proxy = proxy_with_schema(schema);

        // Duplicate "bob" from schema row 2
        proxy.insert_row(1, vec![Value::Int(4), Value::String("bob".into()), Value::Boolean(true)]);
        assert!(matches!(
            proxy.check_table_constraints(1),
            Err(StorageError::ConstraintViolation(_))
        ));

        // Deleting row 2 in the shim resolves the unique violation
        proxy.delete_row(1, 2).unwrap();
        assert!(proxy.check_table_constraints(1).is_ok());
    }
}
