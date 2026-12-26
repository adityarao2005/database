use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use local_engine::storage::{
    StorageError, StorageManager,
    schema::{
        CreateIndex, CreateTable, CreateView, SchemaWrite, TableAlteration,
        constraints::CreateConstraint,
    },
};

use crate::serial::{
    SerialStorageManager, SerialTransaction,
    data::{Constraint, SerialColumn, SerialConstraint, SerialTable, TableDelta},
};

#[async_trait]
impl SchemaWrite<SerialStorageManager> for SerialTransaction {
    async fn create_table(
        &mut self,
        definition: CreateTable,
    ) -> Result<<SerialStorageManager as StorageManager>::TableId, StorageError> {
        if definition.name.is_empty() {
            return Err(StorageError::InvalidInput(
                "table name cannot be empty".to_string(),
            ));
        }
        if self.head.resolve_table(&definition.name).is_some() {
            return Err(StorageError::AlreadyExists(format!(
                "table '{}' already exists",
                definition.name
            )));
        }
        if definition.columns.is_empty() {
            return Err(StorageError::InvalidInput(
                "table must have at least one column".to_string(),
            ));
        }

        let mut seen_names = HashSet::new();
        let mut columns = Vec::with_capacity(definition.columns.len());
        for (idx, spec) in definition.columns.into_iter().enumerate() {
            if spec.name.is_empty() {
                return Err(StorageError::InvalidInput(
                    "column name cannot be empty".to_string(),
                ));
            }
            if !seen_names.insert(spec.name.clone()) {
                return Err(StorageError::InvalidInput(format!(
                    "duplicate column name '{}'",
                    spec.name
                )));
            }
            let col_id = (idx as u64) + 1;
            columns.push(SerialColumn {
                id: col_id,
                name: spec.name,
                data_type: spec.data_type,
                not_null: !spec.is_nullable,
            });
        }

        let table_id = self.head.last_table_id() + 1;
        let current_column_id = columns.len() as u64;
        let table = SerialTable {
            id: table_id,
            name: definition.name,
            columns,
            constraints: HashMap::new(),
            rows: HashMap::new(),
            current_row_id: 0,
            current_column_id,
            current_constraint_id: 0,
        };

        self.try_commit(table_id, |commit| {
            commit.last_table_id = Some(table_id);
            commit.tables.insert(table_id, TableDelta::Create(table));
            Ok(table_id)
        })
    }

    async fn create_constraint(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        definition: CreateConstraint<SerialStorageManager>,
    ) -> Result<<SerialStorageManager as StorageManager>::ConstraintId, StorageError> {
        let constraint = Constraint::from_kind(definition.kind)?;

        let cols = self
            .head
            .get_table_columns(table_id)
            .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?;
        let existing_constraints = self
            .head
            .get_table_constraints(table_id)
            .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?;

        if definition.name.is_empty() {
            return Err(StorageError::InvalidInput(
                "constraint name cannot be empty".to_string(),
            ));
        }
        if existing_constraints
            .iter()
            .any(|c| c.name == definition.name)
        {
            return Err(StorageError::AlreadyExists(format!(
                "constraint '{}' already exists",
                definition.name
            )));
        }

        let col_map: HashMap<u64, &SerialColumn> = cols.iter().map(|c| (c.id, c)).collect();
        let (key_cols, is_pk) = match &constraint {
            Constraint::PrimaryKey { columns } => (columns, true),
            Constraint::Unique { columns } => (columns, false),
        };

        if key_cols.is_empty() {
            return Err(StorageError::InvalidInput(
                "constraint must reference at least one column".to_string(),
            ));
        }
        let mut seen_cols = HashSet::new();
        for col_id in key_cols {
            if !seen_cols.insert(*col_id) {
                return Err(StorageError::InvalidInput(format!(
                    "duplicate column id {col_id} in constraint"
                )));
            }
            let col = col_map
                .get(col_id)
                .ok_or_else(|| StorageError::InvalidInput(format!("unknown column id {col_id}")))?;
            if is_pk && !col.not_null {
                return Err(StorageError::InvalidInput(format!(
                    "primary key column '{}' must be NOT NULL",
                    col.name
                )));
            }
        }

        if is_pk
            && existing_constraints
                .iter()
                .any(|c| matches!(c.constraint, Constraint::PrimaryKey { .. }))
        {
            return Err(StorageError::AlreadyExists(
                "table already has a primary key".to_string(),
            ));
        }

        let constraint_id = self
            .head
            .last_constraint_id(table_id)
            .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?
            + 1;

        let serial_constraint = SerialConstraint {
            id: constraint_id,
            name: definition.name,
            constraint,
        };

        self.try_commit(table_id, |commit| {
            let mut delta = TableDelta::empty_data();
            if let TableDelta::Data {
                last_constraint_id,
                upsert_constraints,
                ..
            } = &mut delta
            {
                *last_constraint_id = Some(constraint_id);
                upsert_constraints.insert(constraint_id, serial_constraint);
            }
            commit.tables.insert(table_id, delta);
            Ok(constraint_id)
        })
    }

    async fn drop_constraint(
        &mut self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        id: <SerialStorageManager as StorageManager>::ConstraintId,
    ) -> Result<(), StorageError> {
        let constraints = self
            .head
            .get_table_constraints(table_id)
            .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?;
        if !constraints.iter().any(|c| c.id == id) {
            return Err(StorageError::NotFound(format!(
                "constraint {id} on table {table_id}"
            )));
        }

        self.try_commit(table_id, |commit| {
            let mut delta = TableDelta::empty_data();
            if let TableDelta::Data {
                deleted_constraints,
                ..
            } = &mut delta
            {
                deleted_constraints.insert(id);
            }
            commit.tables.insert(table_id, delta);
            Ok(())
        })
    }

    async fn alter_table(
        &mut self,
        id: <SerialStorageManager as StorageManager>::TableId,
        alteration: TableAlteration<SerialStorageManager>,
    ) -> Result<(), StorageError> {
        if self.head.get_table_name(id).is_none() {
            return Err(StorageError::NotFound(format!("table {id}")));
        }

        match alteration {
            TableAlteration::Rename { name } => {
                if name.is_empty() {
                    return Err(StorageError::InvalidInput(
                        "table name cannot be empty".to_string(),
                    ));
                }
                if let Some(existing_id) = self.head.resolve_table(&name)
                    && existing_id != id
                {
                    return Err(StorageError::AlreadyExists(format!(
                        "table '{name}' already exists"
                    )));
                }
                self.try_commit(id, |commit| {
                    let mut delta = TableDelta::empty_data();
                    if let TableDelta::Data { name: new_name, .. } = &mut delta {
                        *new_name = Some(name);
                    }
                    commit.tables.insert(id, delta);
                    Ok(())
                })
            }
            TableAlteration::RenameColumn { column_id, name } => {
                if name.is_empty() {
                    return Err(StorageError::InvalidInput(
                        "column name cannot be empty".to_string(),
                    ));
                }
                let cols = self
                    .head
                    .get_table_columns(id)
                    .ok_or_else(|| StorageError::NotFound(format!("table {id}")))?;
                let mut target = cols
                    .iter()
                    .find(|c| c.id == column_id)
                    .cloned()
                    .ok_or_else(|| {
                        StorageError::NotFound(format!("column {column_id} in table {id}"))
                    })?;
                if cols.iter().any(|c| c.id != column_id && c.name == name) {
                    return Err(StorageError::AlreadyExists(format!(
                        "column '{name}' already exists"
                    )));
                }
                target.name = name;

                self.try_commit(id, |commit| {
                    let mut delta = TableDelta::empty_data();
                    if let TableDelta::Data { upsert_columns, .. } = &mut delta {
                        upsert_columns.insert(column_id, target);
                    }
                    commit.tables.insert(id, delta);
                    Ok(())
                })
            }
        }
    }

    async fn drop_table(
        &mut self,
        id: <SerialStorageManager as StorageManager>::TableId,
    ) -> Result<(), StorageError> {
        if self.head.get_table_name(id).is_none() {
            return Err(StorageError::NotFound(format!("table {id}")));
        }

        self.try_commit(id, |commit| {
            commit.tables.insert(id, TableDelta::Tombstone);
            Ok(())
        })
    }

    async fn create_index(
        &mut self,
        definition: CreateIndex<SerialStorageManager>,
    ) -> Result<u64, StorageError> {
        if self.indexes.values().any(|i| i.name == definition.name) {
            return Err(StorageError::AlreadyExists(definition.name));
        }
        let columns = self
            .head
            .get_table_columns(definition.table_id)
            .ok_or_else(|| StorageError::NotFound("index table".into()))?;
        let rows = self
            .head
            .get_table_data(definition.table_id)
            .ok_or_else(|| StorageError::NotFound("index table".into()))?;
        let id = self
            .last_index
            .checked_add(1)
            .ok_or_else(|| StorageError::InvalidInput("index ID overflow".into()))?;
        let mut index = local_engine::storage::index::OrderedIndex::new(
            id,
            definition,
            &columns
                .into_iter()
                .map(|c| (c.id, c.data_type))
                .collect::<Vec<_>>(),
        )?;
        index.rebuild(rows.map(|row| Ok((row.row_id, row.tuple))))?;
        self.indexes.insert(id, index);
        self.last_index = id;
        Ok(id)
    }

    async fn drop_index(&mut self, id: u64) -> Result<(), StorageError> {
        self.indexes
            .remove(&id)
            .ok_or_else(|| StorageError::NotFound(format!("index {id}")))?;
        Ok(())
    }

    async fn replace_view(
        &mut self,
        _id: <SerialStorageManager as StorageManager>::ViewId,
        _definition: CreateView,
    ) -> Result<(), StorageError> {
        Err(StorageError::UnsupportedOperation(
            "views are not supported yet".to_string(),
        ))
    }

    async fn create_view(
        &mut self,
        _definition: CreateView,
    ) -> Result<<SerialStorageManager as StorageManager>::ViewId, StorageError> {
        Err(StorageError::UnsupportedOperation(
            "views are not supported yet".to_string(),
        ))
    }

    async fn drop_view(
        &mut self,
        _id: <SerialStorageManager as StorageManager>::ViewId,
    ) -> Result<(), StorageError> {
        Err(StorageError::UnsupportedOperation(
            "views are not supported yet".to_string(),
        ))
    }
}
