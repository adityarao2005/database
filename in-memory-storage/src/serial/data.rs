use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use engine::helpers::{DataType, Value};
use local_engine::storage::{StorageError, StorageManager, schema::constraints::ConstraintKind};

use crate::serial::SerialStorageManager;

pub type TableId = <SerialStorageManager as StorageManager>::TableId;
pub type RowId = <SerialStorageManager as StorageManager>::RowId;
pub type ColumnId = <SerialStorageManager as StorageManager>::ColumnId;
pub type ConstraintId = <SerialStorageManager as StorageManager>::ConstraintId;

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

    pub fn from_kind(kind: ConstraintKind<SerialStorageManager>) -> Result<Self, StorageError> {
        match kind {
            ConstraintKind::PrimaryKey { columns } => Ok(Constraint::PrimaryKey { columns }),
            ConstraintKind::Unique { columns } => Ok(Constraint::Unique { columns }),
            ConstraintKind::ForeignKey { .. } | ConstraintKind::Check { .. } => {
                Err(StorageError::UnsupportedOperation(
                    "foreign key and check constraints are not supported yet".to_string(),
                ))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SerialSchema {
    pub tables: HashMap<TableId, SerialTable>,
    pub current_table_id: TableId,
    pub indexes: std::collections::BTreeMap<u64, local_engine::storage::index::OrderedIndex>,
    pub last_index: u64,
}

impl SerialSchema {
    pub fn new() -> Self {
        SerialSchema {
            tables: HashMap::new(),
            current_table_id: 0,
            indexes: Default::default(),
            last_index: 0,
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
    pub name: String,
    pub constraint: Constraint,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RowData {
    pub tuple: Vec<Value>,
    pub row_id: RowId,
}

pub trait Storage: Send + Sync {
    fn resolve_table(&self, name: &str) -> Option<TableId>;
    fn get_table_name(&self, table_id: TableId) -> Option<String>;
    fn get_table_columns(&self, table_id: TableId) -> Option<Vec<SerialColumn>>;
    fn get_table_constraints(&self, table_id: TableId) -> Option<Vec<SerialConstraint>>;
    fn get_table_data(&self, table_id: TableId)
    -> Option<Box<dyn Iterator<Item = RowData> + Send>>;
    fn last_table_id(&self) -> TableId;
    fn last_row_id(&self, table_id: TableId) -> Option<RowId>;
    fn last_constraint_id(&self, table_id: TableId) -> Option<ConstraintId>;
    fn row_exists(&self, table_id: TableId, row_id: RowId) -> bool;
    /// Copy one tuple from this immutable snapshot, without buffering a scan.
    fn get_row(&self, table_id: TableId, row_id: RowId) -> Option<RowData>;
    fn apply_to(&self, schema: &mut SerialSchema);
}

pub fn validate_table_constraints(
    storage: &dyn Storage,
    table_id: TableId,
) -> Result<(), StorageError> {
    let Some(cols) = storage.get_table_columns(table_id) else {
        return Ok(());
    };
    let rows: Vec<RowData> = storage
        .get_table_data(table_id)
        .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?
        .collect();
    let constraints = storage
        .get_table_constraints(table_id)
        .ok_or_else(|| StorageError::NotFound(format!("table {table_id}")))?;

    let col_index: HashMap<ColumnId, usize> =
        cols.iter().enumerate().map(|(i, c)| (c.id, i)).collect();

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

    for SerialConstraint { constraint, .. } in &constraints {
        let (key_cols, allow_nulls) = match constraint {
            Constraint::PrimaryKey { columns } => (columns, false),
            Constraint::Unique { columns } => (columns, true),
        };

        let indices: Vec<usize> = key_cols
            .iter()
            .map(|col_id| {
                col_index.get(col_id).copied().ok_or_else(|| {
                    StorageError::InvalidInput(format!("unknown column id {col_id} in constraint"))
                })
            })
            .collect::<Result<_, _>>()?;

        let mut seen_keys: Vec<Vec<&Value>> = Vec::new();
        for row in &rows {
            let key: Vec<&Value> = indices.iter().map(|&idx| &row.tuple[idx]).collect();
            if key.iter().any(|v| matches!(v, Value::Null)) {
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

pub struct BaseStorage {
    pub schema: SerialSchema,
}

impl BaseStorage {
    pub fn new(schema: SerialSchema) -> Self {
        Self { schema }
    }
}

impl Storage for BaseStorage {
    fn get_row(&self, table_id: TableId, row_id: RowId) -> Option<RowData> {
        let tuple = self
            .schema
            .tables
            .get(&table_id)?
            .rows
            .get(&row_id)?
            .clone();
        Some(RowData { tuple, row_id })
    }
    fn resolve_table(&self, name: &str) -> Option<TableId> {
        self.schema
            .tables
            .values()
            .find(|t| t.name == name)
            .map(|t| t.id)
    }

    fn get_table_name(&self, table_id: TableId) -> Option<String> {
        self.schema.tables.get(&table_id).map(|t| t.name.clone())
    }

    fn get_table_columns(&self, table_id: TableId) -> Option<Vec<SerialColumn>> {
        self.schema.tables.get(&table_id).map(|t| t.columns.clone())
    }

    fn get_table_constraints(&self, table_id: TableId) -> Option<Vec<SerialConstraint>> {
        self.schema
            .tables
            .get(&table_id)
            .map(|t| t.constraints.values().cloned().collect())
    }

    fn get_table_data(
        &self,
        table_id: TableId,
    ) -> Option<Box<dyn Iterator<Item = RowData> + Send>> {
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

    fn last_table_id(&self) -> TableId {
        self.schema.current_table_id
    }

    fn last_row_id(&self, table_id: TableId) -> Option<RowId> {
        self.schema.tables.get(&table_id).map(|t| t.current_row_id)
    }

    fn last_constraint_id(&self, table_id: TableId) -> Option<ConstraintId> {
        self.schema
            .tables
            .get(&table_id)
            .map(|t| t.current_constraint_id)
    }

    fn row_exists(&self, table_id: TableId, row_id: RowId) -> bool {
        self.schema
            .tables
            .get(&table_id)
            .is_some_and(|t| t.rows.contains_key(&row_id))
    }

    fn apply_to(&self, _schema: &mut SerialSchema) {}
}

#[derive(Clone, Debug, PartialEq)]
pub enum TableDelta {
    Tombstone,
    Create(SerialTable),
    Data {
        name: Option<String>,
        last_row_id: Option<RowId>,
        last_constraint_id: Option<ConstraintId>,
        upsert_rows: HashMap<RowId, Vec<Value>>,
        deleted_rows: HashSet<RowId>,
        deleted_columns: HashSet<ColumnId>,
        upsert_columns: HashMap<ColumnId, SerialColumn>,
        deleted_constraints: HashSet<ConstraintId>,
        upsert_constraints: HashMap<ConstraintId, SerialConstraint>,
    },
}

impl TableDelta {
    pub fn empty_data() -> Self {
        TableDelta::Data {
            name: None,
            last_row_id: None,
            last_constraint_id: None,
            upsert_rows: HashMap::new(),
            deleted_rows: HashSet::new(),
            deleted_columns: HashSet::new(),
            upsert_columns: HashMap::new(),
            deleted_constraints: HashSet::new(),
            upsert_constraints: HashMap::new(),
        }
    }
}

pub struct Commit {
    pub parent: Arc<dyn Storage>,
    pub tables: HashMap<TableId, TableDelta>,
    pub last_table_id: Option<TableId>,
}

impl Commit {
    pub fn new(parent: Arc<dyn Storage>) -> Self {
        Self {
            parent,
            tables: HashMap::new(),
            last_table_id: None,
        }
    }
}

impl Storage for Commit {
    fn get_row(&self, table_id: TableId, row_id: RowId) -> Option<RowData> {
        match self.tables.get(&table_id) {
            None => self.parent.get_row(table_id, row_id),
            Some(TableDelta::Tombstone) => None,
            Some(TableDelta::Create(table)) => table.rows.get(&row_id).map(|tuple| RowData {
                tuple: tuple.clone(),
                row_id,
            }),
            Some(TableDelta::Data {
                upsert_rows,
                deleted_rows,
                ..
            }) => {
                if deleted_rows.contains(&row_id) {
                    return None;
                }
                upsert_rows
                    .get(&row_id)
                    .map(|tuple| RowData {
                        tuple: tuple.clone(),
                        row_id,
                    })
                    .or_else(|| self.parent.get_row(table_id, row_id))
            }
        }
    }
    fn resolve_table(&self, name: &str) -> Option<TableId> {
        for (&id, delta) in &self.tables {
            match delta {
                TableDelta::Create(t) if t.name == name => return Some(id),
                TableDelta::Data { name: Some(n), .. } if n == name => return Some(id),
                _ => {}
            }
        }

        let parent_id = self.parent.resolve_table(name)?;
        match self.tables.get(&parent_id) {
            Some(TableDelta::Tombstone) => None,
            Some(TableDelta::Data { name: Some(n), .. }) if n != name => None,
            _ => Some(parent_id),
        }
    }

    fn get_table_name(&self, table_id: TableId) -> Option<String> {
        match self.tables.get(&table_id) {
            None => self.parent.get_table_name(table_id),
            Some(TableDelta::Tombstone) => None,
            Some(TableDelta::Create(t)) => Some(t.name.clone()),
            Some(TableDelta::Data { name: Some(n), .. }) => Some(n.clone()),
            Some(TableDelta::Data { name: None, .. }) => self.parent.get_table_name(table_id),
        }
    }

    fn get_table_columns(&self, table_id: TableId) -> Option<Vec<SerialColumn>> {
        match self.tables.get(&table_id) {
            None => self.parent.get_table_columns(table_id),
            Some(TableDelta::Tombstone) => None,
            Some(TableDelta::Create(t)) => Some(t.columns.clone()),
            Some(TableDelta::Data {
                deleted_columns,
                upsert_columns,
                ..
            }) => {
                let parent_cols = self.parent.get_table_columns(table_id)?;
                let mut cols = Vec::with_capacity(parent_cols.len() + upsert_columns.len());
                let mut seen = HashSet::new();

                for col in parent_cols {
                    seen.insert(col.id);
                    if deleted_columns.contains(&col.id) {
                        continue;
                    }
                    if let Some(updated) = upsert_columns.get(&col.id) {
                        cols.push(updated.clone());
                    } else {
                        cols.push(col);
                    }
                }

                let mut added: Vec<SerialColumn> = upsert_columns
                    .iter()
                    .filter(|(id, _)| !seen.contains(id) && !deleted_columns.contains(id))
                    .map(|(_, col)| col.clone())
                    .collect();
                added.sort_by_key(|col| col.id);
                cols.extend(added);

                Some(cols)
            }
        }
    }

    fn get_table_constraints(&self, table_id: TableId) -> Option<Vec<SerialConstraint>> {
        match self.tables.get(&table_id) {
            None => self.parent.get_table_constraints(table_id),
            Some(TableDelta::Tombstone) => None,
            Some(TableDelta::Create(t)) => Some(t.constraints.values().cloned().collect()),
            Some(TableDelta::Data {
                deleted_constraints,
                upsert_constraints,
                ..
            }) => {
                let parent_constraints = self.parent.get_table_constraints(table_id)?;
                let mut constraints = Vec::new();
                let mut seen = HashSet::new();

                for existing in parent_constraints {
                    seen.insert(existing.id);
                    if deleted_constraints.contains(&existing.id) {
                        continue;
                    }
                    if let Some(updated) = upsert_constraints.get(&existing.id) {
                        constraints.push(updated.clone());
                    } else {
                        constraints.push(existing);
                    }
                }

                for (id, constraint) in upsert_constraints {
                    if !seen.contains(id) && !deleted_constraints.contains(id) {
                        constraints.push(constraint.clone());
                    }
                }

                Some(constraints)
            }
        }
    }

    fn get_table_data(
        &self,
        table_id: TableId,
    ) -> Option<Box<dyn Iterator<Item = RowData> + Send>> {
        match self.tables.get(&table_id) {
            None => self.parent.get_table_data(table_id),
            Some(TableDelta::Tombstone) => None,
            Some(TableDelta::Create(t)) => {
                let rows: Vec<RowData> = t
                    .rows
                    .iter()
                    .map(|(&row_id, tuple)| RowData {
                        tuple: tuple.clone(),
                        row_id,
                    })
                    .collect();
                Some(Box::new(rows.into_iter()))
            }
            Some(TableDelta::Data {
                upsert_rows,
                deleted_rows,
                ..
            }) => {
                let parent_rows = self.parent.get_table_data(table_id)?;
                let mut rows: Vec<RowData> = parent_rows
                    .filter(|r| {
                        !deleted_rows.contains(&r.row_id) && !upsert_rows.contains_key(&r.row_id)
                    })
                    .collect();

                rows.extend(
                    upsert_rows
                        .iter()
                        .filter(|(row_id, _)| !deleted_rows.contains(row_id))
                        .map(|(&row_id, tuple)| RowData {
                            tuple: tuple.clone(),
                            row_id,
                        }),
                );

                Some(Box::new(rows.into_iter()))
            }
        }
    }

    fn last_table_id(&self) -> TableId {
        self.last_table_id
            .unwrap_or_else(|| self.parent.last_table_id())
    }

    fn last_row_id(&self, table_id: TableId) -> Option<RowId> {
        match self.tables.get(&table_id) {
            None => self.parent.last_row_id(table_id),
            Some(TableDelta::Tombstone) => None,
            Some(TableDelta::Create(t)) => Some(t.current_row_id),
            Some(TableDelta::Data {
                last_row_id: Some(id),
                ..
            }) => Some(*id),
            Some(TableDelta::Data {
                last_row_id: None, ..
            }) => self.parent.last_row_id(table_id),
        }
    }

    fn last_constraint_id(&self, table_id: TableId) -> Option<ConstraintId> {
        match self.tables.get(&table_id) {
            None => self.parent.last_constraint_id(table_id),
            Some(TableDelta::Tombstone) => None,
            Some(TableDelta::Create(t)) => Some(t.current_constraint_id),
            Some(TableDelta::Data {
                last_constraint_id: Some(id),
                ..
            }) => Some(*id),
            Some(TableDelta::Data {
                last_constraint_id: None,
                ..
            }) => self.parent.last_constraint_id(table_id),
        }
    }

    fn row_exists(&self, table_id: TableId, row_id: RowId) -> bool {
        match self.tables.get(&table_id) {
            None => self.parent.row_exists(table_id, row_id),
            Some(TableDelta::Tombstone) => false,
            Some(TableDelta::Create(t)) => t.rows.contains_key(&row_id),
            Some(TableDelta::Data {
                upsert_rows,
                deleted_rows,
                ..
            }) => {
                if deleted_rows.contains(&row_id) {
                    return false;
                }
                upsert_rows.contains_key(&row_id) || self.parent.row_exists(table_id, row_id)
            }
        }
    }

    fn apply_to(&self, schema: &mut SerialSchema) {
        self.parent.apply_to(schema);

        if let Some(last_id) = self.last_table_id {
            schema.current_table_id = last_id;
        }

        for (&table_id, delta) in &self.tables {
            match delta {
                TableDelta::Tombstone => {
                    schema.tables.remove(&table_id);
                }
                TableDelta::Create(table) => {
                    schema.tables.insert(table_id, table.clone());
                }
                TableDelta::Data {
                    name,
                    last_row_id,
                    last_constraint_id,
                    upsert_rows,
                    deleted_rows,
                    deleted_columns,
                    upsert_columns,
                    deleted_constraints,
                    upsert_constraints,
                } => {
                    let Some(table) = schema.tables.get_mut(&table_id) else {
                        continue;
                    };
                    if let Some(new_name) = name {
                        table.name = new_name.clone();
                    }
                    if let Some(id) = last_row_id {
                        table.current_row_id = *id;
                    }
                    if let Some(id) = last_constraint_id {
                        table.current_constraint_id = *id;
                    }
                    for row_id in deleted_rows {
                        table.rows.remove(row_id);
                    }
                    for (row_id, tuple) in upsert_rows {
                        table.rows.insert(*row_id, tuple.clone());
                    }
                    if !deleted_columns.is_empty() || !upsert_columns.is_empty() {
                        table.columns.retain(|c| !deleted_columns.contains(&c.id));
                        let mut seen = HashSet::new();
                        for col in &mut table.columns {
                            seen.insert(col.id);
                            if let Some(updated) = upsert_columns.get(&col.id) {
                                *col = updated.clone();
                            }
                        }
                        let mut added: Vec<SerialColumn> = upsert_columns
                            .iter()
                            .filter(|(id, _)| !seen.contains(id) && !deleted_columns.contains(id))
                            .map(|(_, c)| c.clone())
                            .collect();
                        added.sort_by_key(|c| c.id);
                        table.columns.extend(added);
                    }
                    for id in deleted_constraints {
                        table.constraints.remove(id);
                    }
                    for (id, constraint) in upsert_constraints {
                        table.constraints.insert(*id, constraint.clone());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet},
        sync::Arc,
    };

    use engine::helpers::{DataType, Value};
    use local_engine::storage::StorageError;

    use super::{
        BaseStorage, Commit, Constraint, RowData, SerialColumn, SerialConstraint, SerialSchema,
        SerialTable, Storage, TableDelta, validate_table_constraints,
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
            ],
            constraints: HashMap::from([(
                1,
                SerialConstraint {
                    id: 1,
                    name: "pk_users".to_string(),
                    constraint: Constraint::PrimaryKey { columns: vec![1] },
                },
            )]),
            rows: HashMap::from([
                (1, vec![Value::Int(1), Value::String("alice".into())]),
                (2, vec![Value::Int(2), Value::String("bob".into())]),
            ]),
            current_row_id: 2,
            current_column_id: 2,
            current_constraint_id: 1,
        }
    }

    #[test]
    fn test_commit_tombstone_shadows_parent() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        schema.current_table_id = 1;
        let base: Arc<dyn Storage> = Arc::new(BaseStorage::new(schema));

        let mut c1 = Commit::new(base.clone());
        c1.tables.insert(1, TableDelta::Tombstone);
        let head: Arc<dyn Storage> = Arc::new(c1);

        assert_eq!(base.resolve_table("users"), Some(1));
        assert_eq!(head.resolve_table("users"), None);
        assert!(head.get_table_data(1).is_none());
        assert!(head.get_table_columns(1).is_none());
        assert!(!head.row_exists(1, 1));
    }

    #[test]
    fn test_commit_chain_merges_and_applies_to_base() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        schema.current_table_id = 1;
        let base: Arc<dyn Storage> = Arc::new(BaseStorage::new(schema.clone()));

        let mut c1 = Commit::new(base);
        c1.tables.insert(
            1,
            TableDelta::Data {
                name: None,
                last_row_id: Some(3),
                last_constraint_id: None,
                upsert_rows: HashMap::from([(
                    3,
                    vec![Value::Int(3), Value::String("carol".into())],
                )]),
                deleted_rows: HashSet::from([2]),
                deleted_columns: HashSet::new(),
                upsert_columns: HashMap::new(),
                deleted_constraints: HashSet::new(),
                upsert_constraints: HashMap::new(),
            },
        );
        let c1: Arc<dyn Storage> = Arc::new(c1);

        let mut c2 = Commit::new(c1);
        c2.tables.insert(
            1,
            TableDelta::Data {
                name: Some("accounts".to_string()),
                last_row_id: None,
                last_constraint_id: None,
                upsert_rows: HashMap::from([(
                    3,
                    vec![Value::Int(3), Value::String("carol_v2".into())],
                )]),
                deleted_rows: HashSet::new(),
                deleted_columns: HashSet::new(),
                upsert_columns: HashMap::new(),
                deleted_constraints: HashSet::new(),
                upsert_constraints: HashMap::new(),
            },
        );

        assert_eq!(c2.resolve_table("users"), None);
        assert_eq!(c2.resolve_table("accounts"), Some(1));
        let mut rows: Vec<RowData> = c2.get_table_data(1).unwrap().collect();
        rows.sort_by_key(|r| r.row_id);
        assert_eq!(
            rows,
            vec![
                RowData {
                    row_id: 1,
                    tuple: vec![Value::Int(1), Value::String("alice".into())],
                },
                RowData {
                    row_id: 3,
                    tuple: vec![Value::Int(3), Value::String("carol_v2".into())],
                },
            ]
        );
        assert!(validate_table_constraints(&c2, 1).is_ok());

        c2.apply_to(&mut schema);
        let applied = schema.tables.get(&1).unwrap();
        assert_eq!(applied.name, "accounts");
        assert_eq!(applied.current_row_id, 3);
        assert!(!applied.rows.contains_key(&2));
        assert_eq!(
            applied.rows.get(&3).unwrap(),
            &vec![Value::Int(3), Value::String("carol_v2".into())]
        );
    }

    #[test]
    fn test_validate_table_constraints_detects_violations() {
        let mut schema = SerialSchema::new();
        schema.tables.insert(1, sample_table(1));
        let base: Arc<dyn Storage> = Arc::new(BaseStorage::new(schema));

        let mut bad = Commit::new(base);
        bad.tables.insert(
            1,
            TableDelta::Data {
                name: None,
                last_row_id: Some(3),
                last_constraint_id: None,
                upsert_rows: HashMap::from([(3, vec![Value::Int(1), Value::String("dup".into())])]),
                deleted_rows: HashSet::new(),
                deleted_columns: HashSet::new(),
                upsert_columns: HashMap::new(),
                deleted_constraints: HashSet::new(),
                upsert_constraints: HashMap::new(),
            },
        );

        assert!(matches!(
            validate_table_constraints(&bad, 1),
            Err(StorageError::ConstraintViolation(_))
        ));
    }
}
