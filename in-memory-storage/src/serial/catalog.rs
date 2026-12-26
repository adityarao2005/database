use std::sync::Arc;

use async_trait::async_trait;
use local_engine::storage::{
    StorageError, StorageManager,
    catalog::{CatalogObjectId, CatalogRead, RelationId},
    schema::{
        ColumnDefinition, ColumnSpec, IndexDefinition, TableDefinition, ViewDefinition,
        constraints::ConstraintDefinition,
    },
};

use crate::serial::{SerialStorageManager, SerialTransaction};

#[async_trait]
impl CatalogRead<SerialStorageManager> for SerialTransaction {
    async fn resolve_relation(
        &self,
        name: &str,
    ) -> Result<Option<RelationId<SerialStorageManager>>, StorageError> {
        Ok(self.head.resolve_table(name).map(RelationId::Table))
    }

    async fn get_table(
        &self,
        id: <SerialStorageManager as StorageManager>::TableId,
    ) -> Result<Option<TableDefinition<SerialStorageManager>>, StorageError> {
        let Some(name) = self.head.get_table_name(id) else {
            return Ok(None);
        };
        let Some(cols) = self.head.get_table_columns(id) else {
            return Ok(None);
        };
        let Some(constraints) = self.head.get_table_constraints(id) else {
            return Ok(None);
        };

        let columns: Arc<[ColumnDefinition<SerialStorageManager>]> = cols
            .into_iter()
            .map(|col| ColumnDefinition {
                id: col.id,
                spec: ColumnSpec {
                    name: col.name,
                    data_type: col.data_type,
                    is_nullable: !col.not_null,
                },
            })
            .collect::<Vec<_>>()
            .into();

        let constraints: Arc<[ConstraintDefinition<SerialStorageManager>]> = constraints
            .into_iter()
            .map(|c| ConstraintDefinition {
                id: c.id,
                name: c.name,
                kind: c.constraint.kind(),
            })
            .collect::<Vec<_>>()
            .into();

        Ok(Some(TableDefinition {
            id,
            name,
            columns,
            indexes: self
                .indexes
                .values()
                .filter(|index| index.table_id == id)
                .map(|index| index.definition())
                .collect::<Vec<_>>()
                .into(),
            constraints,
        }))
    }

    async fn resolve_index(&self, name: &str) -> Result<Option<u64>, StorageError> {
        Ok(self
            .indexes
            .values()
            .find(|index| index.name == name)
            .map(|index| index.id))
    }

    async fn get_index(
        &self,
        id: <SerialStorageManager as StorageManager>::IndexId,
    ) -> Result<Option<IndexDefinition<SerialStorageManager>>, StorageError> {
        Ok(self.indexes.get(&id).map(|index| index.definition()))
    }

    async fn get_column(
        &self,
        table_id: <SerialStorageManager as StorageManager>::TableId,
        id: <SerialStorageManager as StorageManager>::ColumnId,
    ) -> Result<Option<ColumnDefinition<SerialStorageManager>>, StorageError> {
        let Some(cols) = self.head.get_table_columns(table_id) else {
            return Ok(None);
        };
        Ok(cols
            .into_iter()
            .find(|c| c.id == id)
            .map(|col| ColumnDefinition {
                id: col.id,
                spec: ColumnSpec {
                    name: col.name,
                    data_type: col.data_type,
                    is_nullable: !col.not_null,
                },
            }))
    }

    async fn get_view(
        &self,
        _id: <SerialStorageManager as StorageManager>::ViewId,
    ) -> Result<Option<ViewDefinition<SerialStorageManager>>, StorageError> {
        Ok(None)
    }

    async fn get_dependents(
        &self,
        id: CatalogObjectId<SerialStorageManager>,
    ) -> Result<Vec<CatalogObjectId<SerialStorageManager>>, StorageError> {
        use super::data::Constraint;
        let mut dependents = Vec::new();
        let exists = match id {
            CatalogObjectId::Table(id) => self.head.get_table_name(id).is_some(),
            CatalogObjectId::Index(id) => self.indexes.contains_key(&id),
            CatalogObjectId::Constraint(table, id) => self
                .head
                .get_table_constraints(table)
                .is_some_and(|keys| keys.iter().any(|key| key.id == id)),
            CatalogObjectId::Column(table, id) => {
                if !self
                    .head
                    .get_table_columns(table)
                    .is_some_and(|cols| cols.iter().any(|c| c.id == id))
                {
                    return Err(StorageError::NotFound("catalog column".into()));
                }
                for key in self.head.get_table_constraints(table).unwrap_or_default() {
                    let columns = match key.constraint {
                        Constraint::PrimaryKey { columns } | Constraint::Unique { columns } => {
                            columns
                        }
                    };
                    if columns.contains(&id) {
                        dependents.push(CatalogObjectId::Constraint(table, key.id));
                    }
                }
                for index in self
                    .indexes
                    .values()
                    .filter(|index| index.table_id == table && index.columns.contains(&id))
                {
                    dependents.push(CatalogObjectId::Index(index.id));
                }
                true
            }
            CatalogObjectId::View(_) => false,
        };
        if exists {
            Ok(dependents)
        } else {
            Err(StorageError::NotFound("catalog object".into()))
        }
    }
}
