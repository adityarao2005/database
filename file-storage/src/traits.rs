use super::*;
use codec::{Column, Key};
use futures::stream;
use local_engine::storage::{
    catalog::{CatalogObjectId, CatalogRead, RelationId},
    rows::{IndexSearch, Row, RowRead, RowStream, RowWrite},
    schema::{
        ColumnDefinition, ColumnSpec, CreateIndex, CreateTable, CreateView, IndexDefinition,
        SchemaWrite, TableAlteration, TableDefinition, ViewDefinition,
        constraints::{ConstraintDefinition, ConstraintKind, CreateConstraint},
    },
};
use std::collections::BTreeMap;

fn column(c: &Column) -> ColumnDefinition<FileStorageManager> {
    ColumnDefinition {
        id: c.id,
        spec: ColumnSpec {
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            is_nullable: c.nullable,
        },
    }
}
fn definition(table: &Table, catalog: &Catalog) -> TableDefinition<FileStorageManager> {
    TableDefinition {
        id: table.id,
        name: table.name.clone(),
        columns: table.columns.iter().map(column).collect::<Vec<_>>().into(),
        indexes: catalog
            .indexes
            .values()
            .filter(|index| index.table_id == table.id)
            .map(|index| index.definition())
            .collect::<Vec<_>>()
            .into(),
        constraints: table
            .keys
            .iter()
            .map(|key| ConstraintDefinition {
                id: key.id,
                name: key.name.clone(),
                kind: if key.primary {
                    ConstraintKind::PrimaryKey {
                        columns: key.columns.clone(),
                    }
                } else {
                    ConstraintKind::Unique {
                        columns: key.columns.clone(),
                    }
                },
            })
            .collect::<Vec<_>>()
            .into(),
    }
}

#[async_trait]
impl CatalogRead<FileStorageManager> for FileTransaction {
    async fn resolve_relation(
        &self,
        name: &str,
    ) -> Result<Option<RelationId<FileStorageManager>>, StorageError> {
        self.healthy()?;
        Ok(self
            .catalog
            .tables
            .values()
            .find(|t| t.name == name)
            .map(|t| RelationId::Table(t.id)))
    }
    async fn get_table(
        &self,
        id: u64,
    ) -> Result<Option<TableDefinition<FileStorageManager>>, StorageError> {
        self.healthy()?;
        Ok(self
            .catalog
            .tables
            .get(&id)
            .map(|table| definition(table, &self.catalog)))
    }
    async fn get_column(
        &self,
        table_id: u64,
        id: u64,
    ) -> Result<Option<ColumnDefinition<FileStorageManager>>, StorageError> {
        self.healthy()?;
        Ok(self
            .catalog
            .tables
            .get(&table_id)
            .and_then(|t| t.columns.iter().find(|c| c.id == id))
            .map(column))
    }
    async fn resolve_index(&self, name: &str) -> Result<Option<u64>, StorageError> {
        self.healthy()?;
        Ok(self
            .catalog
            .indexes
            .values()
            .find(|index| index.name == name)
            .map(|index| index.id))
    }
    async fn get_index(
        &self,
        id: u64,
    ) -> Result<Option<IndexDefinition<FileStorageManager>>, StorageError> {
        self.healthy()?;
        Ok(self
            .catalog
            .indexes
            .get(&id)
            .map(|index| index.definition()))
    }
    async fn get_view(
        &self,
        _: u64,
    ) -> Result<Option<ViewDefinition<FileStorageManager>>, StorageError> {
        self.healthy()?;
        Ok(None)
    }
    async fn get_dependents(
        &self,
        id: CatalogObjectId<FileStorageManager>,
    ) -> Result<Vec<CatalogObjectId<FileStorageManager>>, StorageError> {
        self.healthy()?;
        let mut dependents = Vec::new();
        let exists = match id {
            CatalogObjectId::Table(id) => self.catalog.tables.contains_key(&id),
            CatalogObjectId::Column(table_id, id) => {
                let table = self.table(table_id)?;
                if !table.columns.iter().any(|c| c.id == id) {
                    return Err(StorageError::NotFound("catalog column".into()));
                }
                for key in table.keys.iter().filter(|key| key.columns.contains(&id)) {
                    dependents.push(CatalogObjectId::Constraint(table_id, key.id));
                }
                for index in self
                    .catalog
                    .indexes
                    .values()
                    .filter(|index| index.table_id == table_id && index.columns.contains(&id))
                {
                    dependents.push(CatalogObjectId::Index(index.id));
                }
                true
            }
            CatalogObjectId::Constraint(table, id) => self
                .catalog
                .tables
                .get(&table)
                .is_some_and(|t| t.keys.iter().any(|c| c.id == id)),
            CatalogObjectId::Index(id) => self.catalog.indexes.contains_key(&id),
            _ => false,
        };
        if exists {
            Ok(dependents)
        } else {
            Err(StorageError::NotFound("catalog object".into()))
        }
    }
}

#[async_trait]
impl SchemaWrite<FileStorageManager> for FileTransaction {
    async fn create_table(&mut self, request: CreateTable) -> Result<u64, StorageError> {
        self.healthy()?;
        if request.name.is_empty() || request.columns.is_empty() || request.columns.len() > 4096 {
            return Err(invalid("table requires a name and 1..4096 columns"));
        }
        if self.catalog.tables.values().any(|t| t.name == request.name) {
            return Err(StorageError::AlreadyExists(request.name));
        }
        let mut names = HashSet::new();
        let mut columns = Vec::new();
        for (i, c) in request.columns.into_iter().enumerate() {
            if c.name.is_empty() || !names.insert(c.name.clone()) {
                return Err(invalid("empty or repeated column name"));
            }
            if matches!(
                c.data_type,
                DataType::Null | DataType::Char { length: 0 } | DataType::Varchar { max_length: 0 }
            ) {
                return Err(invalid("unsupported column type or zero length"));
            }
            columns.push(Column {
                id: i as u64 + 1,
                name: c.name,
                data_type: c.data_type,
                nullable: c.is_nullable,
            });
        }
        let id = next(self.catalog.last_table)?;
        self.install(Table {
            id,
            name: request.name,
            columns,
            keys: vec![],
            last_row: 0,
            last_constraint: 0,
            rows: BTreeMap::new(),
        })?;
        self.catalog.last_table = id;
        Ok(id)
    }
    async fn create_constraint(
        &mut self,
        table_id: u64,
        request: CreateConstraint<FileStorageManager>,
    ) -> Result<u64, StorageError> {
        let mut table = self.table(table_id)?.clone();
        if request.name.is_empty() {
            return Err(invalid("constraint requires a name"));
        }
        if table.keys.iter().any(|c| c.name == request.name) {
            return Err(StorageError::AlreadyExists(request.name));
        }
        let (primary, columns) = match request.kind {
            ConstraintKind::PrimaryKey { columns } => (true, columns),
            ConstraintKind::Unique { columns } => (false, columns),
            _ => return Err(unsupported()),
        };
        if primary && table.keys.iter().any(|c| c.primary) {
            return Err(invalid("table already has a primary key"));
        }
        if columns.is_empty() {
            return Err(invalid("key requires columns"));
        }
        let mut seen = HashSet::new();
        for id in &columns {
            let column = table
                .columns
                .iter()
                .find(|c| c.id == *id)
                .ok_or_else(|| invalid("unknown key column"))?;
            if !seen.insert(*id) || (primary && column.nullable) {
                return Err(invalid("repeated or nullable primary-key column"));
            }
        }
        let id = next(table.last_constraint)?;
        table.last_constraint = id;
        table.keys.push(Key {
            id,
            name: request.name,
            primary,
            columns,
        });
        self.install(table)?;
        Ok(id)
    }
    async fn drop_constraint(&mut self, table_id: u64, id: u64) -> Result<(), StorageError> {
        let mut table = self.table(table_id)?.clone();
        if !table.keys.iter().any(|c| c.id == id) {
            return Err(StorageError::NotFound(format!("constraint {id}")));
        }
        table.keys.retain(|c| c.id != id);
        self.install(table)
    }
    async fn alter_table(
        &mut self,
        id: u64,
        alteration: TableAlteration<FileStorageManager>,
    ) -> Result<(), StorageError> {
        let mut table = self.table(id)?.clone();
        match alteration {
            TableAlteration::Rename { name } => {
                if name.is_empty() {
                    return Err(invalid("empty table name"));
                }
                if self
                    .catalog
                    .tables
                    .values()
                    .any(|t| t.id != id && t.name == name)
                {
                    return Err(StorageError::AlreadyExists(name));
                }
                table.name = name;
            }
            TableAlteration::RenameColumn { column_id, name } => {
                if name.is_empty() {
                    return Err(invalid("empty column name"));
                }
                if table
                    .columns
                    .iter()
                    .any(|c| c.id != column_id && c.name == name)
                {
                    return Err(StorageError::AlreadyExists(name));
                }
                table
                    .columns
                    .iter_mut()
                    .find(|c| c.id == column_id)
                    .ok_or_else(|| StorageError::NotFound(format!("column {column_id}")))?
                    .name = name;
            }
        }
        self.install(table)
    }
    async fn drop_table(&mut self, id: u64) -> Result<(), StorageError> {
        self.table(id)?;
        self.catalog.tables.remove(&id);
        self.catalog.indexes.retain(|_, index| index.table_id != id);
        self.dirty = true;
        Ok(())
    }
    async fn create_index(
        &mut self,
        request: CreateIndex<FileStorageManager>,
    ) -> Result<u64, StorageError> {
        self.healthy()?;
        if self
            .catalog
            .indexes
            .values()
            .any(|index| index.name == request.name)
        {
            return Err(StorageError::AlreadyExists(request.name));
        }
        let table = self.table(request.table_id)?;
        let id = next(self.catalog.last_index)?;
        let mut index = local_engine::storage::index::OrderedIndex::new(
            id,
            request,
            &table
                .columns
                .iter()
                .map(|c| (c.id, c.data_type.clone()))
                .collect::<Vec<_>>(),
        )?;
        index.rebuild(
            table
                .rows
                .iter()
                .map(|(&id, &blob)| self.read_row(blob).map(|row| (id, row))),
        )?;
        self.catalog.indexes.insert(id, index);
        self.catalog.last_index = id;
        self.dirty = true;
        Ok(id)
    }
    async fn drop_index(&mut self, id: u64) -> Result<(), StorageError> {
        self.healthy()?;
        self.catalog
            .indexes
            .remove(&id)
            .ok_or_else(|| StorageError::NotFound(format!("index {id}")))?;
        self.dirty = true;
        Ok(())
    }
    async fn create_view(&mut self, _: CreateView) -> Result<u64, StorageError> {
        self.healthy()?;
        Err(unsupported())
    }
    async fn replace_view(&mut self, _: u64, _: CreateView) -> Result<(), StorageError> {
        self.healthy()?;
        Err(unsupported())
    }
    async fn drop_view(&mut self, _: u64) -> Result<(), StorageError> {
        self.healthy()?;
        Err(unsupported())
    }
}

#[async_trait]
impl RowRead<FileStorageManager> for FileTransaction {
    async fn scan(&self, id: u64) -> Result<RowStream<FileStorageManager>, StorageError> {
        let table = self.table(id)?;
        let columns: Arc<[ColumnDefinition<FileStorageManager>]> =
            table.columns.iter().map(column).collect::<Vec<_>>().into();
        let mut rows = table.rows.clone().into_iter();
        let pool = self.pool.clone();
        let aborted = self.aborted.clone();
        let mut finished = false;
        Ok(Box::pin(stream::iter(std::iter::from_fn(move || {
            if finished {
                return None;
            }
            let (row_id, blob) = rows.next()?;
            let result = transaction_pool(&pool, &aborted, |pool| {
                codec::decode_row(&pool.read(blob, ROW)?)
            });
            if result.is_err() {
                finished = true;
            }
            Some(result.map(|values| Row {
                columns: columns.clone(),
                values,
                row_id,
            }))
        }))))
    }
    async fn lookup(
        &self,
        id: u64,
        search: IndexSearch,
    ) -> Result<RowStream<FileStorageManager>, StorageError> {
        self.healthy()?;
        let index = self
            .catalog
            .indexes
            .get(&id)
            .ok_or_else(|| StorageError::NotFound(format!("index {id}")))?;
        let ids = index.lookup(search)?;
        let table = self.table(index.table_id)?;
        let columns = definition(table, &self.catalog).columns;
        let mut rows = record_result(
            &self.aborted,
            ids.into_iter()
                .map(|id| {
                    table
                        .rows
                        .get(&id)
                        .copied()
                        .map(|blob| (id, blob))
                        .ok_or_else(|| StorageError::Unusable("index refers to missing row".into()))
                })
                .collect::<Result<Vec<_>, _>>(),
        )?
        .into_iter();
        let pool = self.pool.clone();
        let aborted = self.aborted.clone();
        let mut finished = false;
        Ok(Box::pin(stream::iter(std::iter::from_fn(move || {
            if finished {
                return None;
            }
            let (row_id, blob) = rows.next()?;
            let result = transaction_pool(&pool, &aborted, |pool| {
                codec::decode_row(&pool.read(blob, ROW)?)
            });
            if result.is_err() {
                finished = true;
            }
            Some(result.map(|values| Row {
                columns: columns.clone(),
                values,
                row_id,
            }))
        }))))
    }
}

#[async_trait]
impl RowWrite<FileStorageManager> for FileTransaction {
    async fn insert(&mut self, id: u64, rows: &[&[Value]]) -> Result<Vec<u64>, StorageError> {
        let mut table = self.table(id)?.clone();
        if rows.is_empty() {
            return Ok(vec![]);
        }
        // Validate and encode the entire batch before allocating any pages.
        let encoded = rows
            .iter()
            .map(|row| {
                validate_row(&table, row)?;
                codec::encode_row(row).map_err(storage_io)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut ids = Vec::with_capacity(rows.len());
        for bytes in encoded {
            let row_id = next(table.last_row)?;
            let blob = self.with_pool(|pool| pool.append(&bytes, ROW))?;
            table.rows.insert(row_id, blob);
            table.last_row = row_id;
            ids.push(row_id);
        }
        self.install(table)?;
        Ok(ids)
    }
    async fn update(&mut self, id: u64, updates: &[(u64, &[Value])]) -> Result<(), StorageError> {
        let mut table = self.table(id)?.clone();
        if updates.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let mut encoded = Vec::with_capacity(updates.len());
        for (row_id, row) in updates {
            if !table.rows.contains_key(row_id) {
                return Err(StorageError::NotFound(format!("row {row_id}")));
            }
            if !seen.insert(*row_id) {
                return Err(invalid("duplicate update row ID"));
            }
            validate_row(&table, row)?;
            encoded.push((*row_id, codec::encode_row(row).map_err(storage_io)?));
        }
        for (row_id, bytes) in encoded {
            table
                .rows
                .insert(row_id, self.with_pool(|pool| pool.append(&bytes, ROW))?);
        }
        self.install(table)
    }
    async fn delete(&mut self, id: u64, ids: &[u64]) -> Result<(), StorageError> {
        let mut table = self.table(id)?.clone();
        if ids.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::new();
        for row_id in ids {
            if !table.rows.contains_key(row_id) {
                return Err(StorageError::NotFound(format!("row {row_id}")));
            }
            if !seen.insert(*row_id) {
                return Err(invalid("duplicate delete row ID"));
            }
        }
        for row_id in ids {
            table.rows.remove(row_id);
        }
        self.install(table)
    }
}
